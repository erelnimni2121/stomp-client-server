import sqlite3
import socket
import os
import sys

DB_FILE = "spl-net.db"
PORT = 7778
HOST = "0.0.0.0"  

def initialize_database():

    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS users
                 (username TEXT PRIMARY KEY,
                  password TEXT NOT NULL,
                  registration_date TEXT)''')

    c.execute('''CREATE TABLE IF NOT EXISTS login_history
                 (id INTEGER PRIMARY KEY AUTOINCREMENT,
                  username TEXT NOT NULL,
                  login_time TEXT NOT NULL,
                  logout_time TEXT,
                  FOREIGN KEY(username) REFERENCES users(username))''')

    c.execute('''CREATE TABLE IF NOT EXISTS file_tracking
                 (id INTEGER PRIMARY KEY AUTOINCREMENT,
                  username TEXT NOT NULL,
                  filename TEXT NOT NULL,
                  upload_time TEXT NOT NULL,
                  game_channel TEXT,
                  FOREIGN KEY(username) REFERENCES users(username))''')

    conn.commit()
    conn.close()
    print(f"Database {DB_FILE} initialized successfully.")

def run_server():
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        server_socket.bind((HOST, PORT))
        server_socket.listen(5)
        print(f"SQL Server listening on port {PORT}...")

        while True:
            client_socket, addr = server_socket.accept()
            try:
                data = b""
                while True:
                    packet = client_socket.recv(1024)
                    if not packet:
                        break
                    data += packet
                    if b'\0' in data:
                        break
                
                decoded_data = data.decode('utf-8').strip('\0')
                
                if decoded_data:
                    print(f"Executing SQL: {decoded_data}")
                    response = execute_sql(decoded_data)
                    client_socket.sendall((response + '\0').encode('utf-8'))
            
            except Exception as e:
                print(f"Error handling client: {e}")
            finally:
                client_socket.close()

    except KeyboardInterrupt:
        print("\nServer stopping...")
    finally:
        server_socket.close()

def execute_sql(sql):

    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    response = ""

    try:
        c.execute(sql)

        if sql.strip().upper().startswith("SELECT"):
            rows = c.fetchall()
            response = "SUCCESS" + "".join(["|" + str(row) for row in rows])
        else:
            conn.commit()
            response = "SUCCESS"

    except sqlite3.Error as e:
        response = f"ERROR: {e}"
        print(f"SQL Error: {e}")
    
    finally:
        conn.close()

    return response

if __name__ == '__main__':

    initialize_database()
    run_server()