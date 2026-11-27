
import socket
import os
import hashlib
import struct

HOST = "0.0.0.0"
PORT = 5001

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SERVER_DIR = os.path.join(BASE_DIR, "backup-data-server1")

os.makedirs(SERVER_DIR, exist_ok=True)


def receive_exact(conn, size):
    data = b""

    while len(data) < size:
        packet = conn.recv(size - len(data))

        if not packet:
            raise ConnectionError("Connection closed unexpectedly")

        data += packet

    return data


def calculate_checksum(data):
    return hashlib.sha256(data).hexdigest()


def handle_client(conn, address):
    print(f"Connection established with {address}")

    try:
        filename_length = struct.unpack("!I", receive_exact(conn, 4))[0]
        filename = receive_exact(conn, filename_length).decode()

        chunk_number = struct.unpack("!I", receive_exact(conn, 4))[0]
        chunk_size = struct.unpack("!Q", receive_exact(conn, 8))[0]

        chunk_data = receive_exact(conn, chunk_size)
        received_checksum = receive_exact(conn, 64).decode()

        calculated_checksum = calculate_checksum(chunk_data)

        if received_checksum != calculated_checksum:
            conn.sendall(b"ERROR: Checksum mismatch")
            print("Checksum verification failed")
            return

        safe_filename = os.path.basename(filename)
        output_name = f"{safe_filename}.chunk{chunk_number}"
        output_path = os.path.join(SERVER_DIR, output_name)

        with open(output_path, "wb") as file:
            file.write(chunk_data)

        conn.sendall(b"SUCCESS")

        print(f"Received chunk {chunk_number} of {safe_filename}")
        print(f"SHA-256: {calculated_checksum}")

    except Exception as error:
        print(f"Error: {error}")

        try:
            conn.sendall(b"ERROR")
        except OSError:
            pass

    finally:
        conn.close()


def start_server():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    server.bind((HOST, PORT))
    server.listen(5)

    print(f"Backup server running on port {PORT}")
    print(f"Storage directory: {SERVER_DIR}")

    while True:
        conn, address = server.accept()
        handle_client(conn, address)


if __name__ == "__main__":
    start_server()
