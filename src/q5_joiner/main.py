import logging
import os
import signal
import threading

from common import message_protocol
from common.heartbeat import HeartbeatResponder
from common.middleware import GroupMember, GroupSender
from common.middleware.middleware import MessageMiddlewareCloseError
from common.state_storage import ClientStateStorage

ID = int(os.environ["ID"])
MOM_HOST = os.environ["MOM_HOST"]
NEW_ARTICLES_GROUP = os.environ["NEW_ARTICLES_GROUP"]
SUM_PARTIAL_LENGTH_GROUP = os.environ["SUM_PARTIAL_LENGTH_GROUP"]
RESULTS_GROUP = os.environ["RESULTS_GROUP"]
EXPECTED_WORDSUM_EOFS = int(os.environ["EXPECTED_WORDSUM_EOFS"])
EXPECTED_WORDCOUNTER_EOFS = int(os.environ["EXPECTED_WORDCOUNTER_EOFS"])
GATEWAY_AMOUNT = int(os.environ["GATEWAY_AMOUNT"])
STORAGE_PATH = os.environ["STORAGE_PATH"]
DATA_PATH = os.environ["DATA_PATH"]
BATCH_SIZE = int(os.environ["BATCH_SIZE"])

class Q5Joiner:
    """
    Joiner for the Q5 query. It receives messages from the word sum and word counter nodes, accumulates the new articles and their lengths, and sends the final results to the gateway when all EOFs have been received.
    """
    def __init__(self):
        """
        Initializes the Q5Joiner by setting up the input group members for new articles and sum partial length, the results sender to the gateway, buffers for global statistics, and EOF tracking for each client. It also sets up a lock for thread-safe operations and creates the storage directory if it doesn't exist.
        """
        self._new_articles = GroupMember(MOM_HOST, NEW_ARTICLES_GROUP, ID)
        self._sum_partial_length = GroupMember(MOM_HOST, SUM_PARTIAL_LENGTH_GROUP, ID)
        self._results_sender = GroupSender(MOM_HOST, RESULTS_GROUP, GATEWAY_AMOUNT)
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._finalizing_clients = set()
        os.makedirs(STORAGE_PATH, exist_ok=True)
        os.makedirs(DATA_PATH, exist_ok=True)
        self._storage = ClientStateStorage(
            STORAGE_PATH,
            lambda: {
                "total_words": 0,
                "total_articles": 0,
                "word_sum_eofs": [],
                "word_counter_eofs": [],
                "aof_size": 0,
            },
        )
        self._storage.load(on_recover=self._on_recover)
        clients_to_finalize = []
        with self._lock:
            for client_id in self._storage.get_client_ids():
                if self._mark_for_finalization_if_ready(client_id):
                    clients_to_finalize.append(client_id)
        for client_id in clients_to_finalize:
            self._finalize_query(client_id)
        signal.signal(signal.SIGTERM, self._handle_sigterm)

    def _on_recover(self, client_id, state, eofs, pending_sends):
        self._init_client_defaults(state)
        file_path = self._client_file_path(client_id)
        if os.path.exists(file_path):
            os.truncate(file_path, state["aof_size"])

    def _init_client_defaults(self, state):
        state.setdefault("total_words", 0)
        state.setdefault("total_articles", 0)
        state.setdefault("word_sum_eofs", [])
        state.setdefault("word_counter_eofs", [])
        state.setdefault("aof_size", 0)
        finalization = state.setdefault("finalization", {})
        finalization.setdefault("offset", 0)
        finalization.setdefault("batch_index", 0)
        finalization.setdefault("eof_sent", False)
        finalization.setdefault("text_done", False)
        return state
    
    def _handle_sigterm(self, signum, frame):
        """
        Handles the SIGTERM signal by stopping the input consumer threads for both new articles and sum partial length. This allows the joiner to finish processing any remaining messages before shutting down.
        """
        logging.info("Received SIGTERM signal")
        self._new_articles.stop_consuming_threadsafe()
        self._sum_partial_length.stop_consuming_threadsafe()

    def _close(self):
        """
        Closes the input group members for new articles and sum partial length, and the results sender, handling any exceptions that may occur during the close operation.
        """
        for connection in (self._new_articles, self._sum_partial_length, self._results_sender):
            try:
                connection.close()
            except MessageMiddlewareCloseError as e:
                logging.error(e)
    
    def _client_file_path(self, client_id):
        """
        Returns the file path for the new articles of a given client.
        """
        return os.path.join(DATA_PATH, f"new_articles_client_{client_id}.txt")

    def _ensure_state(self, client_id):
        return self._init_client_defaults(self._storage.get_state(client_id))

    def _is_client_active(self, client_id):
        return not (self._storage.is_completed(client_id) or client_id in self._finalizing_clients)

    def _mark_for_finalization_if_ready(self, client_id):
        """
        Marks the client for finalization if all expected EOFs have arrived.
        Must be called while holding self._lock.
        """
        if not self._is_client_active(client_id):
            return False
        state = self._ensure_state(client_id)
        if (
            len(state["word_sum_eofs"]) >= EXPECTED_WORDSUM_EOFS
            and len(state["word_counter_eofs"]) >= EXPECTED_WORDCOUNTER_EOFS
        ):
            self._finalizing_clients.add(client_id)
            return True
        return False

    def _process_new_articles(self, client_id, message_id, records):
        with self._lock:
            if not self._is_client_active(client_id):
                return
            if self._storage.is_duplicate_msg(client_id, message_id):
                logging.debug("Duplicate new-articles message %s for client %s, ignoring.", message_id, client_id)
                return

            state = self._ensure_state(client_id)
            payload = "".join(f"{message_id}\t{url}\t{length}\n" for url, length in records)
            if payload:
                with open(self._client_file_path(client_id), "a", encoding="utf-8") as f:
                    f.write(payload)
                    f.flush()
                    state["aof_size"] = f.tell()
            self._storage.mark_msg_seen(client_id, message_id)
            self._storage.persist(client_id)

    def _process_articles_eof(self, client_id, message_id, sender_id):
        """
        Processes incoming EOF messages for new articles by tracking the sender IDs for each client. If all expected EOFs have been received for a client, it checks if the processing is complete and finalizes the query if so.
        """
        logging.info(f"Received EOF from word sum {sender_id} for client {client_id}")
        should_finalize = False
        with self._lock:
            if not self._is_client_active(client_id):
                return
            if self._storage.is_duplicate_eof(client_id, f"word_sum:{sender_id}"):
                return

            state = self._ensure_state(client_id)
            if sender_id not in state["word_sum_eofs"]:
                state["word_sum_eofs"].append(sender_id)
            self._storage.add_eof(client_id, message_id, f"word_sum:{sender_id}")
            self._storage.persist(client_id)
            should_finalize = self._mark_for_finalization_if_ready(client_id)
        if should_finalize:
            self._finalize_query(client_id)

    def _process_sum_partial_length(self, client_id, message_id, totals):
        """
        Processes incoming sum partial length messages by updating the global statistics for the specified client with the total words and total articles received from a word counter. This allows accumulating the overall statistics for each client, which will be used later to calculate the mean length of abstracts for old articles.
        """
        words, articles = totals
        with self._lock:
            if not self._is_client_active(client_id):
                return
            if self._storage.is_duplicate_msg(client_id, message_id):
                logging.debug("Duplicate sum-partial message %s for client %s, ignoring.", message_id, client_id)
                return
            state = self._ensure_state(client_id)
            state["total_words"] += words
            state["total_articles"] += articles
            self._storage.mark_msg_seen(client_id, message_id)
            self._storage.persist(client_id)

    def _process_sum_partial_length_eof(self, client_id, message_id, sender_id):
        """
        Processes incoming EOF messages for sum partial length by tracking the sender IDs for each client. If all expected EOFs have been received for a client, it checks if the processing is complete and finalizes the query if so.
        """
        logging.info(f"Received EOF from {sender_id} for client {client_id}")
        should_finalize = False
        with self._lock:
            if not self._is_client_active(client_id):
                return
            if self._storage.is_duplicate_eof(client_id, f"word_counter:{sender_id}"):
                return

            state = self._ensure_state(client_id)
            if sender_id not in state["word_counter_eofs"]:
                state["word_counter_eofs"].append(sender_id)
            self._storage.add_eof(client_id, message_id, f"word_counter:{sender_id}")
            self._storage.persist(client_id)
            should_finalize = self._mark_for_finalization_if_ready(client_id)
        if should_finalize:
            self._finalize_query(client_id)

    def _process_abort(self, client_id):
        """
        Cleans up the new_articles file and persisted state for an aborted client.
        """
        with self._lock:
            if self._storage.is_completed(client_id):
                return
            logging.debug(f"Aborting and cleaning up client {client_id}")
            self._finalizing_clients.discard(client_id)
            file_path = self._client_file_path(client_id)
            if os.path.exists(file_path):
                try:
                    os.remove(file_path)
                except OSError as e:
                    logging.error(f"Error removing file {file_path}: {e}")
            self._storage.mark_completed(client_id)

    def _parse_article_line(self, client_id, raw_line, offset):
        """
        Parses a line from the new articles file, extracting the URL and length of the article. It handles potential errors in decoding and formatting, logging any issues encountered. If the line is valid, it returns a tuple containing the URL and length; otherwise, it returns None.
        """
        try:
            line = raw_line.decode("utf-8").rstrip("\r\n")
        except UnicodeDecodeError:
            logging.error("Discarding malformed UTF-8 article record for client %s at offset %d", client_id, offset)
            return None
        fields = line.split("\t")
        if len(fields) == 3:
            _article_message_id, url, length_str = fields
        elif len(fields) == 2:
            url, length_str = fields
        else:
            logging.error("Discarding malformed article record for client %s: %r", client_id, line)
            return None
        try:
            return url, int(length_str)
        except ValueError:
            logging.error("Discarding malformed article length for client %s: %r", client_id, length_str)
            return None

    def _read_next_batch(self, f, client_id, old_articles_average):
        """
        Reads the next batch of articles from the file, filtering out those with lengths less than or equal to the average length of old articles. It returns a list of valid articles, the new file offset, and a boolean indicating whether the end of the file has been reached.
        """
        batch = []
        text_done = False
        while len(batch) < BATCH_SIZE:
            raw_line = f.readline()
            if not raw_line:
                text_done = True
                break
            parsed = self._parse_article_line(client_id, raw_line, f.tell())
            if parsed is None:
                continue
            url, length = parsed
            if length > old_articles_average:
                batch.append([url, length])

        return batch, f.tell(), text_done

    def _send_and_persist_results(self, client_id, file_path, finalization, old_articles_average):
        """
        Sends the accumulated results for a client in batches to the gateway and persists the finalization state. It reads the new articles file, filters articles based on their length compared to the average length of old articles, and sends each batch as a serialized message. The method also updates the finalization state with the current offset, batch index, and whether all text has been processed.
        """
        if finalization["text_done"]:
            return
        if not os.path.exists(file_path):
            with self._lock:
                finalization["text_done"] = True
                self._storage.persist(client_id)
            return
        offset = finalization["offset"]
        batch_index = finalization["batch_index"]
        text_done = False
        with open(file_path, "rb") as f:
            f.seek(offset)
            while not text_done:
                batch, offset, text_done = self._read_next_batch(f, client_id, old_articles_average)
                if batch:
                    message = message_protocol.internal.serialize_query_result(
                        client_id,
                        message_protocol.internal.Query.Q5,
                        batch,
                        message_id=f"q5_join_{ID}.{batch_index}",
                    )
                    with self._send_lock:
                        self._results_sender.send(message)
                    batch_index += 1
                with self._lock:
                    finalization["offset"] = offset
                    finalization["batch_index"] = batch_index
                    finalization["text_done"] = text_done
                    self._storage.persist(client_id)

    def _send_and_persist_eof(self, client_id, finalization):
        """
        Sends an EOF message to the gateway for a client and persists the finalization state. It checks if the EOF has already been sent, and if not, it serializes and broadcasts the EOF message. The method then updates the finalization state to indicate that the EOF has been sent and persists this information.
        """
        if finalization["eof_sent"]:
            return
        eof_message = message_protocol.internal.serialize_query_eof(
            client_id,
            message_protocol.internal.Query.Q5,
            ID,
            message_id=f"q5_join_{ID}.eof",
        )
        with self._send_lock:
            self._results_sender.broadcast(eof_message)
        with self._lock:
            finalization["eof_sent"] = True
            self._storage.persist(client_id)

    def _finalize_query(self, client_id):
        """
        Finalizes the query for a client by calculating the average length of old articles, sending the accumulated results in batches to the gateway, and sending an EOF message. It also cleans up the new articles file and marks the client as completed in the storage. The method ensures thread-safe operations using locks and handles any exceptions that may occur during the finalization process.
        """
        try:
            with self._lock:
                if self._storage.is_completed(client_id):
                    return
                state = self._ensure_state(client_id)
                total_words = state["total_words"]
                total_articles = state["total_articles"]
                finalization = state["finalization"]
            logging.info("Finalizing query for client %s", client_id)
            old_articles_average = (total_words / total_articles) if total_articles > 0 else 0.0
            file_path = self._client_file_path(client_id)
            self._send_and_persist_results(client_id, file_path, finalization, old_articles_average)
            self._send_and_persist_eof(client_id, finalization)
            if os.path.exists(file_path):
                os.remove(file_path)
            with self._lock:
                self._storage.mark_completed(client_id)
        finally:
            with self._lock:
                self._finalizing_clients.discard(client_id)

    def _process_new_articles_message(self, message, ack, nack):
        """
        Processes incoming messages for new articles by deserializing them and determining their type. Depending on the message type (DATA or EOF), it calls the appropriate processing method.
        """
        try:
            msg_type, client_id, message_id, args = message_protocol.internal.deserialize(message)
            if msg_type == message_protocol.internal.MsgType.DATA:
                self._process_new_articles(client_id, message_id, *args)
            elif msg_type == message_protocol.internal.MsgType.EOF:
                self._process_articles_eof(client_id, message_id, *args)
            elif msg_type == message_protocol.internal.MsgType.ABORT_CLIENT:
                self._process_abort(client_id)
            else:
                logging.error(f"Discarding message with unexpected type: {msg_type}")
            ack()
        except (ValueError, TypeError, AttributeError) as e:
            logging.error(f"Discarding malformed message: {e!r}")
            ack()
        except Exception as e:
            logging.error(f"Error processing new-articles message: {e!r}")
            nack()

    def _process_sum_partial_length_message(self, message, ack, nack):
        """
        Processes incoming messages for sum partial length by deserializing them and determining their type. Depending on the message type (DATA or EOF), it calls the appropriate processing method.
        """
        try:
            msg_type, client_id, message_id, args = message_protocol.internal.deserialize(message)
            if msg_type == message_protocol.internal.MsgType.DATA:
                self._process_sum_partial_length(client_id, message_id, *args)
            elif msg_type == message_protocol.internal.MsgType.EOF:
                self._process_sum_partial_length_eof(client_id, message_id, *args)
            elif msg_type == message_protocol.internal.MsgType.ABORT_CLIENT:
                self._process_abort(client_id)
            else:
                logging.error(f"Discarding message with unexpected type: {msg_type}")
            ack()
        except (ValueError, TypeError, AttributeError) as e:
            logging.error(f"Discarding malformed message: {e!r}")
            ack()
        except Exception as e:
            logging.error(f"Error processing sum-partial message: {e!r}")
            nack()

    def start(self):
        """
        Starts the Q5Joiner service by creating and starting two threads for consuming messages from the new articles and sum partial length group members. It waits for both threads to finish and ensures proper cleanup by closing the connections.
        """
        t1 = threading.Thread(target=self._new_articles.start_consuming, args=(self._process_new_articles_message,))
        t2 = threading.Thread(target=self._sum_partial_length.start_consuming, args=(self._process_sum_partial_length_message,))

        t1.start()
        t2.start()

        try:
            t1.join()
            t2.join()
        finally:
            self._close()

def main():
    logging.basicConfig(level=logging.INFO)
    logging.info("Starting Q5 joiner service...")
    heartbeat_responder = HeartbeatResponder()
    heartbeat_responder.start()
    q5_joiner = Q5Joiner()
    try:
        q5_joiner.start()
    finally:
        heartbeat_responder.stop()
    return 0

if __name__ == "__main__":
    main()