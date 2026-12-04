import json

class MsgType:
    """
    Enumerates the different types of internal messages used in the protocol.
    Each message type is associated with a unique integer value.
    Attributes:
        DATA (int): Represents a data message containing records.
        EOF (int): Represents an end-of-file message indicating no more data will be sent.
        QUERY_RESULT (int): Represents a message containing the results of a query.
        QUERY_EOF (int): Represents a message indicating that all results for a query have been sent.
        ABORT_CLIENT (int): Represents a message indicating that the client should be aborted.
    Each internal message carries a unique `message_id`.
    """
    DATA = 1
    EOF = 2
    QUERY_RESULT = 3
    QUERY_EOF = 4
    ABORT_CLIENT = 5

class Query:
    """
    Enumerates the different types of queries that can be performed.
    Each query type is associated with a unique integer value.
    """
    Q1 = 1
    Q2 = 2
    Q3 = 3
    Q4 = 4
    Q5 = 5


def _serialize(fields):
    """
    Serializes the given fields into a JSON-encoded byte string.
    """
    return json.dumps(fields).encode("utf-8")

def serialize_data(client_id, records, message_id=0):
    """
    Serializes a data message containing records for a specific client.
    """
    return _serialize([
        MsgType.DATA,
        client_id,
        message_id,
        records,
    ])

def serialize_eof(client_id, sender_id, message_id=0):
    """
    Serializes an EOF (End of File) message for a specific client, indicating that no more data will be sent from the sender identified by `sender_id`.
    The receiver can use the `sender_id` to track which senders have completed sending data.
    """
    return _serialize([
        MsgType.EOF,
        client_id,
        message_id,
        sender_id,
    ])

def serialize_query_result(client_id, query, records, message_id=0):
    """
    Serializes a query result message for a specific client. The message includes the query type and the associated records.
    """
    return _serialize([
        MsgType.QUERY_RESULT,
        client_id,
        message_id,
        query,
        records,
    ])

def serialize_query_eof(client_id, query, sender_id, message_id=0):
    """
    Serializes a query EOF (End of File) message for a specific client, indicating that all results for the specified query have been sent from the sender identified by `sender_id`.
    """
    return _serialize([
        MsgType.QUERY_EOF,
        client_id,
        message_id,
        query,
        sender_id,
    ])

def serialize_abort(client_id, message_id=0):
    """
    Serializes an ABORT_CLIENT message indicating that the client disconnected or aborted and all its state should be discarded.
    """
    return _serialize([
        MsgType.ABORT_CLIENT,
        client_id,
        message_id,
    ])

def deserialize(message):
    """
    Deserializes a message and separates its type, client ID, message ID, and payload arguments.
    Returns:
        tuple: Message type, client ID, message ID, and payload arguments.
    """
    [msg_type, client_id, message_id, *args] = json.loads(message.decode("utf-8"))
    return msg_type, client_id, message_id, args