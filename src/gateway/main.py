import logging
import os
import signal
import socket
import queue
import threading

from common.heartbeat import HeartbeatResponder
from common.middleware import GroupSender, GroupMember
from common.state_storage import atomic_write_json, read_json
import message_handler
from common import message_protocol

MOM_HOST = os.environ["MOM_HOST"]
INPUT_GROUP = os.environ["INPUT_GROUP"]
OUTPUT_GROUP = os.environ["OUTPUT_GROUP"]
SERVER_HOST = os.environ["SERVER_HOST"]
SERVER_PORT = int(os.environ["SERVER_PORT"])
PARSER_AMOUNT = int(os.environ["PARSER_AMOUNT"])
IMAGE_DOWNLOADER_AMOUNT = int(os.environ["IMAGE_DOWNLOADER_AMOUNT"])
Q3_AGGREGATOR_AMOUNT = int(os.environ["Q3_AGGREGATOR_AMOUNT"])
STORAGE_PATH = os.environ["STORAGE_PATH"]
ACTIVE_CLIENTS_PATH = os.path.join(STORAGE_PATH, "active_clients.json")
GATEWAY_ID = 0
EXPECTED_QUERY_EOFS = {
    message_protocol.internal.Query.Q1: PARSER_AMOUNT,
    message_protocol.internal.Query.Q2: IMAGE_DOWNLOADER_AMOUNT * PARSER_AMOUNT,
    message_protocol.internal.Query.Q3: Q3_AGGREGATOR_AMOUNT,
    message_protocol.internal.Query.Q4: 1,  # Q4 joiner
    message_protocol.internal.Query.Q5: 1,  # Q5 joiner
}

class ClientConnection:
    """
    Represents a connection with a client. It holds the socket, message handler, outgoing message queue, and a closed event to signal when the connection is closed.
    """
    def __init__(self, client_socket, message_handler):
        self.socket = client_socket
        self.message_handler = message_handler
        self.outgoing = queue.Queue()
        self.closed = threading.Event()

class ConsumerController:
    """
    Controls the registration of a GroupMember and allows for requesting a stop of message consumption in a thread-safe manner.
    """
    def __init__(self):
        self._lock = threading.Lock()
        self._member = None
        self._stop_requested = False

    """
    Registers a GroupMember to the controller. If a stop has already been requested, it will immediately stop the member from consuming messages.
    """
    def register(self, member):
        with self._lock:
            self._member = member
            should_stop = self._stop_requested
        if should_stop:
            member.stop_consuming_threadsafe()

    """
    Requests the registered GroupMember to stop consuming messages in a thread-safe manner. If no member is registered yet, it sets a flag to stop when a member is registered.
    """
    def request_stop(self):
        with self._lock:
            self._stop_requested = True
            member = self._member
        if member is not None:
            member.stop_consuming_threadsafe()

def persist_active_clients(clients_by_id):
    """
    Persists the list of currently active client IDs atomically to disk.
    Must be called while holding `client_lock`.
    """
    atomic_write_json(ACTIVE_CLIENTS_PATH, sorted(clients_by_id.keys()))


def broadcast_aborted_clients():
    """
    Checks if there were active clients persisted before a crash/restart, broadcasts
    an ABORT_CLIENT message so downstream nodes clean up their state, and clears the file.
    """
    aborted_clients = read_json(ACTIVE_CLIENTS_PATH, default=[])
    if not aborted_clients:
        return
    output_group = GroupSender(MOM_HOST, OUTPUT_GROUP, PARSER_AMOUNT)
    try:
        for client_id in aborted_clients:
            logging.info(f"Broadcasting ABORT_CLIENT for interrupted client {client_id}")
            output_group.broadcast(message_protocol.internal.serialize_abort(client_id))
    finally:
        output_group.close()
    atomic_write_json(ACTIVE_CLIENTS_PATH, [])

def handle_client_request(connection, clients_by_id, client_lock):
    """
    Handles incoming messages from the client. It receives Wikipedia articles and sends them to the output group. It also handles the end of records signal and sends an acknowledgment back to the client.
    """
    output_group = GroupSender(MOM_HOST, OUTPUT_GROUP, PARSER_AMOUNT)
    client_socket = connection.socket
    client_id = connection.message_handler.client_id
    registered = False
    try:
        while True:
            msg_type, data = message_protocol.external.recv_msg(client_socket)
            if msg_type == message_protocol.external.MsgType.WIKI_ARTICLE:
                message_id, articles = data
                serialized_message = connection.message_handler.serialize_article_message(articles, message_id)
                if not registered:
                    with client_lock:
                        clients_by_id[client_id] = connection
                        persist_active_clients(clients_by_id)
                    registered = True
                output_group.send(serialized_message)
                connection.outgoing.put((message_protocol.external.MsgType.ACK, message_id))
            elif msg_type == message_protocol.external.MsgType.END_OF_RECORDS:
                message_id = data
                logging.info("Received end of records signal.")
                serialized_message = connection.message_handler.serialize_eof_message(message_id)
                if not registered:
                    with client_lock:
                        clients_by_id[client_id] = connection
                        persist_active_clients(clients_by_id)
                    registered = True
                output_group.broadcast(serialized_message)
                connection.outgoing.put((message_protocol.external.MsgType.ACK, message_id))
                return
    except socket.error:
        logging.error("The connection with the client was lost.")
        if registered:
            with client_lock:
                clients_by_id.pop(client_id, None)
                persist_active_clients(clients_by_id)
    except Exception as e:
        logging.error(e)
    finally:
        output_group.close()


def delete_condition_ready(client_id, ended_querys):
    """
    Checks if all expected end-of-query results have been received for a given client. Returns True if all expected EOFs are present, otherwise returns False.
    """
    for query, expected_eofs in EXPECTED_QUERY_EOFS.items():
        if query not in ended_querys[client_id]:
            return False
        if len(ended_querys[client_id][query]) < expected_eofs:
            return False
    return True

def is_new_result(seen_results, client_id, query, message_id):
    """
    Records the message_id of a query result for a given client. Returns False if that message_id was already received for the same query, which happens when a node resends a result after recovering from a crash.
    """
    if client_id not in seen_results:
        seen_results[client_id] = {}
    if query not in seen_results[client_id]:
        seen_results[client_id][query] = set()
    if message_id in seen_results[client_id][query]:
        return False
    seen_results[client_id][query].add(message_id)
    return True

def forget_query_results(seen_results, client_id, query):
    """
    Deletes the message_ids received for a query of a client once the query has ended.
    """
    if client_id in seen_results:
        seen_results[client_id].pop(query, None)
        if len(seen_results[client_id]) == 0:
            del seen_results[client_id]
            
def query_ended(ended_querys, client_id, query):
    """
    Returns True if all the expected EOFs of a query were already received for a given client.
    """
    if client_id not in ended_querys:
        return False
    if query not in ended_querys[client_id]:
        return False
    return len(ended_querys[client_id][query]) == EXPECTED_QUERY_EOFS[query]

def handle_query_eof(outgoing, ended_querys, seen_results, client_id, query, sender_id):
    """
    Handles the end of a query for a specific client. Returns True if all the queries of the client have ended.
    """
    if client_id not in ended_querys:
        ended_querys[client_id] = {}
    if query not in ended_querys[client_id]:
        ended_querys[client_id][query] = set()
    if sender_id in ended_querys[client_id][query]:
        logging.info(f"Discarding duplicate EOF from {sender_id} of query {query} for client {client_id}")
        return False
    ended_querys[client_id][query].add(sender_id)
    if len(ended_querys[client_id][query]) == EXPECTED_QUERY_EOFS[query]:
        outgoing.put((message_protocol.external.MsgType.END_OF_QUERY_RESULTS, query))
        forget_query_results(seen_results, client_id, query)
        if delete_condition_ready(client_id, ended_querys):
            del ended_querys[client_id]
            return True
    return False

def handle_client_response(clients_by_id, client_lock, consumer_controller):
    """
    Handles incoming messages from the input group. It processes query results and end-of-query signals, delivering them to the appropriate client connections. It also manages acknowledgments and error handling.
    """
    input_group = GroupMember(MOM_HOST, INPUT_GROUP, GATEWAY_ID)
    ended_querys = {}
    seen_results = {}   # client_id -> {query: set de message_id} de los resultados ya enviados al cliente

    def _consume_result(message, ack, nack):
        client_id = None
        try:
            type_message, client_id, message_id, fields = message_protocol.internal.deserialize(message)
            with client_lock:
                connection = clients_by_id.get(client_id)
            if connection is None:
                ack()
                return
            if type_message == message_protocol.internal.MsgType.QUERY_EOF:
                query, sender_id = fields
                client_finished = handle_query_eof(connection.outgoing, ended_querys, seen_results, client_id, query, sender_id)
                if client_finished:
                    with client_lock:
                        clients_by_id.pop(client_id, None)
                        persist_active_clients(clients_by_id)
                    connection.outgoing.put(None)
            else:
                query, records = fields
                if query_ended(ended_querys, client_id, query):
                    logging.info(f"Discarding result {message_id} of ended query {query} for client {client_id}")
                elif is_new_result(seen_results, client_id, query, message_id):
                    connection.outgoing.put((message_protocol.external.MsgType.QUERY_RESULT, (query, records),))
                else:
                    logging.info(f"Discarding duplicate result {message_id} of query {query} for client {client_id}")
            ack()
        except socket.error:
            logging.error("The connection with the client was lost.")
            if client_id is not None:
                with client_lock:
                    clients_by_id.pop(client_id, None)
                    persist_active_clients(clients_by_id)
            nack()
        except Exception as e:
            logging.error(e)
            ack()
            input_group.stop_consuming()
    try:
        input_group.purge()
        consumer_controller.register(input_group)
        input_group.start_consuming(_consume_result)
    except Exception:
        logging.exception("Error en Rabbit")
    finally:
        try:
            input_group.close()
        except Exception:
            logging.exception("Error closing Rabbit consumer")

def handle_client_send(connection, clients_by_id, client_lock):
    """
    Handles outgoing messages to the client. It retrieves messages from the outgoing queue and sends them to the client socket. It handles different message types, including query results and end-of-query notifications.
    """
    outgoing_seq = 1
    try:
        while True:
            message = connection.outgoing.get()
            if message is None:
                break
            msg_type, data = message
            if msg_type == message_protocol.external.MsgType.QUERY_RESULT:
                query, result = data
                message_protocol.external.send_msg(connection.socket, msg_type, outgoing_seq, query, result)
                outgoing_seq += 1
            elif msg_type == message_protocol.external.MsgType.END_OF_QUERY_RESULTS:
                message_protocol.external.send_msg(connection.socket, msg_type, outgoing_seq, data)
                outgoing_seq += 1
            elif msg_type == message_protocol.external.MsgType.ACK:
                message_protocol.external.send_msg(connection.socket, msg_type, data)
            else:
                message_protocol.external.send_msg(connection.socket, msg_type)
    except socket.error:
        logging.error("Connection with the client was lost")
        with client_lock:
            if clients_by_id.pop(connection.message_handler.client_id, None) is not None:
                persist_active_clients(clients_by_id)
    finally:
        connection.closed.set()

def handle_sigterm(server_socket, clients_by_id, client_lock, sigterm_received):
    """
    Handles the SIGTERM signal. It shuts down the server socket and signals all client connections to close their sockets and stop processing.
    """
    try:
        server_socket.shutdown(socket.SHUT_RDWR)
    except:
        pass
    sigterm_received.set()
    with client_lock:
        for connection in clients_by_id.values():
            try:
                connection.socket.shutdown(socket.SHUT_RDWR)
                connection.closed.set()
                connection.outgoing.put(None)
            except:
                pass

def main():
    logging.basicConfig(level=logging.INFO)
    heartbeat_responder = HeartbeatResponder()
    heartbeat_responder.start()
    clients_by_id = {}
    client_lock = threading.Lock()
    sigterm_received = threading.Event()
    consumer_controller = ConsumerController()
    response_handler_thread = threading.Thread(target=handle_client_response, args=(clients_by_id, client_lock, consumer_controller,), daemon=True)
    response_handler_thread.start()
    broadcast_aborted_clients()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
            server_socket.bind((SERVER_HOST, SERVER_PORT))
            server_socket.listen()
            signal.signal(
                signal.SIGTERM,
                lambda signum, frame: handle_sigterm(server_socket, clients_by_id, client_lock, sigterm_received),
            )
            while True:
                try:
                    client_socket, _ = server_socket.accept()
                    message_handler_instance = message_handler.MessageHandler()
                    connection = ClientConnection(client_socket, message_handler_instance)
                    threading.Thread(target=handle_client_send, args=(connection, clients_by_id, client_lock), daemon=True).start()
                    threading.Thread(target=handle_client_request, args=(connection, clients_by_id, client_lock), daemon=True).start()
                except socket.error:
                    if sigterm_received.is_set():
                        logging.info("SIGTERM received. Shutting down the server...")
                        break
                except Exception as e:
                    logging.error(f"An error occurred: {e}")
    finally:
        consumer_controller.request_stop()
        response_handler_thread.join()
        heartbeat_responder.stop()
    return 0


if __name__ == "__main__":
    main()