import grpc
import threading
import signal
import protos.chat_pb2
import protos.chat_pb2_grpc

from typing import Dict, List
from concurrent import futures
from google.protobuf import empty_pb2


_MESSAGE_HISTORY: List[str] = []
_USER_OFFSETS: Dict[str, int] = {}
_HISTORY_LOCK = threading.Lock()


def _get_username(context: grpc.ServicerContext) -> str:
    """Extract the username from the RPC metadata."""
    metadata = dict(context.invocation_metadata()) if context else {}
    return metadata.get("username", "anon")


def _format_message(username: str, raw_content: str) -> str:
    """Format the message content consistently."""
    raw_content = raw_content.strip()
    prefix = f"{username}:"
    if raw_content.lower().startswith(prefix.lower()):
        body = raw_content.split(":", 1)[1].strip()
    else:
        body = raw_content
    return f"{username}: {body}" if body else f"{username}:"


class Greeter(protos.chat_pb2_grpc.GreeterServicer):
    def sendMessage(self, request, context):
        username = _get_username(context)
        formatted = _format_message(username, request.content)
        with _HISTORY_LOCK:
            _MESSAGE_HISTORY.append(formatted)
        print(f"Stored message: {formatted}")
        return empty_pb2.Empty()

    def receiveMessages(self, request, context):
        username = _get_username(context)
        with _HISTORY_LOCK:
            start_index = _USER_OFFSETS.get(username, 0)
            snapshot = _MESSAGE_HISTORY[start_index:]
            _USER_OFFSETS[username] = len(_MESSAGE_HISTORY)
        for content in snapshot:
            yield protos.chat_pb2.Message(content=content)

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    protos.chat_pb2_grpc.add_GreeterServicer_to_server(Greeter(), server)
    server.add_insecure_port("[::]:50051")
    server.start()
    print("Starting server on port 50051... (Ctrl+C to stop)")

    def _handle_sigint(signum, frame):
        print("\nShutting down server...")
        server.stop(grace=None)

    signal.signal(signal.SIGINT, _handle_sigint)

    server.wait_for_termination()

if __name__ == "__main__":
    serve()