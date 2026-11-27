
import socket
import os
import hashlib
import struct

CHUNK_SIZE = 64 * 1024

# Backup server addresses
STORAGE_NODES = [
    ("10.0.0.2", 5001),
    ("10.0.0.3", 5001)
]


def calculate_checksum(data):
    return hashlib.sha256(data).hexdigest()


def send_exactly(sock, data):
    sock.sendall(data)


def send_chunk(server, filename, chunk_number, chunk_data):
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(10)
        sock.connect(server)

        encoded_filename = os.path.basename(filename).encode()
        checksum = calculate_checksum(chunk_data).encode()

        send_exactly(sock, struct.pack("!I", len(encoded_filename)))
        send_exactly(sock, encoded_filename)
        send_exactly(sock, struct.pack("!I", chunk_number))
        send_exactly(sock, struct.pack("!Q", len(chunk_data)))
        send_exactly(sock, chunk_data)
        send_exactly(sock, checksum)

        response = sock.recv(1024).decode()

        print(f"Server {server[0]}: {response}")

        sock.close()
        return response == "SUCCESS"

    except Exception as error:
        print(f"Failed to send to {server[0]}: {error}")
        return False


def upload_file(filepath):
    if not os.path.isfile(filepath):
        print("File not found!")
        return

    filename = os.path.basename(filepath)
    chunk_number = 0

    with open(filepath, "rb") as file:
        while True:
            chunk_data = file.read(CHUNK_SIZE)

            if not chunk_data:
                break

            print(f"\nUploading chunk {chunk_number}")

            successful_servers = 0

            for server in STORAGE_NODES:
                if send_chunk(server, filename, chunk_number, chunk_data):
                    successful_servers += 1

            if successful_servers == 0:
                print("Upload failed: no backup server received the chunk.")
                return

            if successful_servers < len(STORAGE_NODES):
                print("Warning: Some backup servers did not receive the chunk.")

            chunk_number += 1

    print(f"\nUpload completed: {filename}")
    print(f"Total chunks: {chunk_number}")


if __name__ == "__main__":
    filepath = input("Enter file path: ").strip()
    upload_file(filepath)
