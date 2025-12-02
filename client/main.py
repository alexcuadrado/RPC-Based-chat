import sys
import time
import grpc
import threading
import protos.chat_pb2
import protos.chat_pb2_grpc

from typing import Tuple
from google.protobuf import empty_pb2


PROMPT_TEMPLATE = "{username} --> "

def _metadata(username: str) -> Tuple[Tuple[str, str], ...]:
    """Attach username so the server can identify the client."""
    return (("username", username),)

def _print_prompt(username: str) -> None:
    """Print the input prompt for the user."""
    prompt = PROMPT_TEMPLATE.format(username=username)
    print(f"\r{prompt}", end="", flush=True)


def _clear_previous_line() -> None:
    """Remove the last prompt line so the transcript only shows chat messages."""
    if not sys.stdout.isatty():
        return
    sys.stdout.write("\033[F")  # move cursor up
    sys.stdout.write("\r\033[K")  # clear lien
    sys.stdout.flush()

def _get_messages(stub: protos.chat_pb2_grpc.GreeterStub, username: str):
    """Wrapper that mimics a getMessages RPC."""
    return stub.receiveMessages(empty_pb2.Empty(), metadata=_metadata(username))

def _receive_messages(stub: protos.chat_pb2_grpc.GreeterStub, username: str, stop_event: threading.Event) -> None:
    """Continuously receive and print messages from the server."""
    welcome = f"....... Welcome {username}!"
    print(welcome)
    while not stop_event.is_set():
        try:
            message_stream = _get_messages(stub, username)
            for message in message_stream:
                content = message.content.strip()
                if content:
                    print(f"\r{content}")
                    _print_prompt(username)
            time.sleep(1)
        except grpc.RpcError as exc:
            print(f"\nConnection lost ({exc.code().name}). Retrying...")
            time.sleep(1)

def run():
    username = input("Choose a username: ").strip()
    if not username:
        print("Username is required.")
        sys.exit(1)

    with grpc.insecure_channel("localhost:50051") as channel:
        stub = protos.chat_pb2_grpc.GreeterStub(channel)
        stop_event = threading.Event()
        receiver = threading.Thread(target=_receive_messages, args=(stub, username, stop_event), daemon=True)
        receiver.start()

        try:
            while True:
                user_input = input(PROMPT_TEMPLATE.format(username=username)).strip()
                _clear_previous_line()
                if user_input.lower() in {"/exit", "/quit"}:
                    break
                if not user_input:
                    continue
                payload = protos.chat_pb2.Message(content=f"{username}: {user_input}")
                try:
                    stub.sendMessage(payload, metadata=_metadata(username))
                except grpc.RpcError as exc:
                    print(f"\nUnable to send message ({exc.code().name}). Waiting for server...")
                    time.sleep(1)
        except KeyboardInterrupt:
            print("\nExiting chat...")
        finally:
            stop_event.set()
            receiver.join(timeout=1)
        
if __name__ == "__main__":
    run()