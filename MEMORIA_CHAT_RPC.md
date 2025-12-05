# Memoria: Chat basado en RPC con gRPC

## 1. Objetivo del proyecto

El objetivo del proyecto es implementar un sistema de chat sencillo usando **gRPC** como tecnología de comunicación remota. La idea principal es:

- Tener un **servidor central** que reciba y almacene mensajes de texto.
- Tener **múltiples clientes** que se conectan al servidor:
  - Pueden **enviar** mensajes.
  - Pueden **recibir** los mensajes que se han enviado desde que se conectaron (o desde su último “pull”).

La arquitectura es **cliente-servidor** clásica, pero usando **RPC** (Remote Procedure Call) en lugar de sockets manuales o HTTP tradicional. La interfaz entre cliente y servidor se define mediante un archivo `.proto` y se genera código tanto para el servidor como para el cliente.

---

## 2. Definición del servicio (capa `protos/`)

### 2.1. Estructura de los mensajes

En `protos/chat.proto` (reflejado en `protos/chat_pb2.py`) se define el mensaje principal:

```proto
message Message {
  string content = 1;
}
```

A nivel de Python, esto se traduce en la clase `Message` (en `chat_pb2.py`), que básicamente es un contenedor con un atributo de tipo cadena `content`. En este atributo se guarda el texto del chat, normalmente en la forma `"usuario: mensaje"`.

### 2.2. Servicio gRPC `Greeter`

El archivo `.proto` define el servicio:

```proto
service Greeter {
  rpc sendMessage(Message) returns (google.protobuf.Empty);
  rpc receiveMessages(google.protobuf.Empty) returns (stream Message);
}
```

Esto define dos RPC:

1. `sendMessage`:
   - El cliente envía un `Message` con el contenido de texto.
   - El servidor responde con `Empty` (solo confirmación, sin datos adicionales).

2. `receiveMessages`:
   - El cliente envía un `Empty`, sin datos.
   - El servidor devuelve un **flujo** (stream) de `Message`, uno detrás de otro.

En Python, `chat_pb2_grpc.py` genera:

- `GreeterStub` (lado cliente): métodos `sendMessage` y `receiveMessages` para invocar RPC.
- `GreeterServicer` (lado servidor): interfaz a implementar.
- Función `add_GreeterServicer_to_server` para registrar el servicio en el servidor gRPC.

---

## 3. Servidor: `server/main.py`

El servidor implementa la lógica del servicio `Greeter` y mantiene el **estado global** del chat en memoria.

### 3.1. Estado global y concurrencia

Variables globales principales:

```python
_MESSAGE_HISTORY: List[str] = []
_USER_OFFSETS: Dict[str, int] = {}
_HISTORY_LOCK = threading.Lock()
```

- `_MESSAGE_HISTORY`:
  - Lista de cadenas.
  - Cada elemento representa un mensaje almacenado, típicamente `"username: mensaje"`.
  - Orden cronológico de los mensajes.

- `_USER_OFFSETS`:
  - Diccionario `username -> índice`.
  - Para cada usuario, almacena el índice del histórico hasta donde ese usuario ha recibido mensajes.
  - Esto permite saber **qué mensajes nuevos** se deben enviar a cada usuario en la próxima llamada a `receiveMessages`.

- `_HISTORY_LOCK`:
  - Mutex para proteger el acceso concurrente a `_MESSAGE_HISTORY` y `_USER_OFFSETS`.
  - gRPC puede atender múltiples peticiones en paralelo, por lo que es necesario evitar el acceso a las variables a la vez.

### 3.2. Extracción de metadatos: identificación de usuario

```python
def _get_username(context: grpc.ServicerContext) -> str:
    metadata = dict(context.invocation_metadata()) if context else {}
    return metadata.get("username", "anon")
```

- Cada llamada RPC incluye metadatos (key-value).
- El cliente manda el `username` en estos metadatos.
- Si por alguna razón no viene definido, se usa `"anon"` como valor por defecto.
- Esto evita tener que incluir el nombre de usuario dentro del propio `Message` de forma obligatoria; se manda de forma ortogonal en el canal de gRPC.

### 3.3. Normalización del mensaje

```python
def _format_message(username: str, raw_content: str) -> str:
    raw_content = raw_content.strip()
    prefix = f"{username}:"
    if raw_content.lower().startswith(prefix.lower()):
        body = raw_content.split(":", 1)[1].strip()
    else:
        body = raw_content
    return f"{username}: {body}" if body else f"{username}:"
```

- Esta función intenta garantizar que todos los mensajes del historial sigan el mismo formato:
  - Prefijo `"username: "` seguido del texto.
- Si el contenido recibido ya empieza por `username:`, se elimina ese prefijo para no duplicarlo.
- Si no hay contenido (cadena vacía), al menos se almacena `"username:"`.
- Esto da cierta robustez ante clientes que puedan estructurar su `content` de distinta manera.

### 3.4. Implementación del servicio `Greeter`

```python
class Greeter(protos.chat_pb2_grpc.GreeterServicer):
    def sendMessage(self, request, context):
        ...
    def receiveMessages(self, request, context):
        ...
```

#### 3.4.1. `sendMessage`

```python
def sendMessage(self, request, context):
    username = _get_username(context)
    formatted = _format_message(username, request.content)
    with _HISTORY_LOCK:
        _MESSAGE_HISTORY.append(formatted)
    print(f"Stored message: {formatted}")
    return empty_pb2.Empty()
```

- Recupera el `username` de los metadatos.
- Normaliza el mensaje llamando a `_format_message`.
- Bloquea el candado `_HISTORY_LOCK` y añade el mensaje al final del histórico.
- Imprime el mensaje por consola del servidor (logging simple).
- Devuelve un `Empty` al cliente para indicar que se ha procesado correctamente.

#### 3.4.2. `receiveMessages`

```python
def receiveMessages(self, request, context):
    username = _get_username(context)
    with _HISTORY_LOCK:
        start_index = _USER_OFFSETS.get(username, 0)
        snapshot = _MESSAGE_HISTORY[start_index:]
        _USER_OFFSETS[username] = len(_MESSAGE_HISTORY)
    for content in snapshot:
        yield protos.chat_pb2.Message(content=content)
```

- Identifica al usuario con `_get_username`.
- Dentro de la sección crítica:
  - Calcula el índice `start_index` a partir de `_USER_OFFSETS`. Si el usuario es nuevo, empieza en 0.
  - Obtiene un `snapshot` de los mensajes a partir de `start_index` hasta el final.
  - Actualiza `_USER_OFFSETS[username]` al final del historial actual, marcando estos mensajes como “entregados”.
- Después, itera por el snapshot y, para cada string, hace `yield Message(content=content)`.
- Aunque el RPC está declarado como `unary_stream`, aquí el servidor no mantiene un stream “infinito”, sino que devuelve un bloque de mensajes nuevos y después termina. El cliente vuelve a llamar periódicamente, lo que implementa un patrón de **polling por bloques**.

### 3.5. Configuración y ciclo de vida del servidor

```python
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
```

- Crea un servidor gRPC con un `ThreadPoolExecutor` para gestionar peticiones concurrentes.
- Registra la implementación de `Greeter`.
- Abre el puerto `50051` sin TLS (`insecure`).
- Imprime un mensaje indicando que está levantado.
- Define un manejador de señal `SIGINT` para parar el servidor de forma ordenada.
- `wait_for_termination()` bloquea el hilo principal hasta que el servidor se detenga.

---

## 4. Cliente: `client/main.py`

El cliente implementa una **interfaz de consola** que permite:

- Introducir un nombre de usuario.
- Enviar mensajes de texto al servidor.
- Recibir en segundo plano los mensajes nuevos.

### 4.1. Gestión de metadatos y prompt

```python
PROMPT_TEMPLATE = "{username} --> "
```

- Plantilla para el prompt que se muestra al escribir mensajes.

```python
def _metadata(username: str) -> Tuple[Tuple[str, str], ...]:
    return (("username", username),)
```

- Devuelve una tupla con el metadato `("username", username)`.
- Este metadato se envía en **cada llamada** a `sendMessage` y `receiveMessages`.

```python
def _print_prompt(username: str) -> None:
    prompt = PROMPT_TEMPLATE.format(username=username)
    print(f"\r{prompt}", end="", flush=True)
```

- Repinta el prompt para que el usuario sepa dónde escribir, usando `\r` para volver al inicio de la línea.

```python
def _clear_previous_line() -> None:
    if not sys.stdout.isatty():
        return
    sys.stdout.write("\033[F")  # subir una línea
    sys.stdout.write("\r\033[K")  # limpiar la línea
    sys.stdout.flush()
```

- Si la salida es un terminal interactivo, mueve el cursor a la línea anterior y la borra.
- Esto evita que se acumulen demasiadas líneas de prompt y mantiene la consola más “limpia”.

### 4.2. Recepción de mensajes en un hilo separado

```python
def _get_messages(stub, username):
    return stub.receiveMessages(empty_pb2.Empty(), metadata=_metadata(username))
```

- Envuelve la llamada al RPC `receiveMessages` con los metadatos adecuados.

```python
def _receive_messages(stub, username, stop_event):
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
```

- Esta función se ejecuta en un hilo **daemon**.
- Muestra un mensaje de bienvenida al usuario.
- En bucle:
  - Llama a `receiveMessages` y obtiene un iterador de mensajes.
  - Para cada mensaje del stream:
    - Muestra el contenido sobrescribiendo el comienzo de línea (`\r`).
    - Vuelve a pintar el prompt para no perder el contexto visual.
  - Cuando el stream acaba (no hay más mensajes pendientes según el servidor), el hilo duerme 1 segundo y vuelve a hacer la llamada.
- Si hay un error gRPC (`RpcError`), informa y reintenta después de una pequeña pausa.
- La condición de salida es `stop_event.is_set()`, que se activa al cerrar el cliente.

### 4.3. Bucle principal de entrada de usuario

```python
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
```

- Pide al usuario que elija un nombre.
- Abre un canal gRPC inseguro contra `localhost:50051`.
- Crea un `GreeterStub` para invocar las RPC.
- Crea el `stop_event` y lanza el hilo receptor.
- En el hilo principal:
  - Muestra el prompt y lee una línea del usuario.
  - Limpia la línea anterior para controlar la estética de la consola.
  - Si el usuario escribe `/exit` o `/quit`, sale del bucle.
  - Si la entrada está vacía, la ignora.
  - Construye un `Message` donde `content` es `"username: mensaje"`.
  - Invoca `sendMessage` con los metadatos de usuario.
  - Si hay error en el envío, lo informa y espera 1 segundo.
- Al finalizar (por comando o `Ctrl+C`), se marca el `stop_event` y se espera (con timeout) a que el hilo receptor termine.

---

## 5. Flujo completo del sistema

1. Se arranca el servidor (`server/main.py`), que queda escuchando en `:50051`.
2. Cada usuario ejecuta el cliente (`client/main.py`), elige un nombre y se conecta al servidor.
3. El hilo receptor del cliente se encarga de ir **pidiendo mensajes nuevos** periódicamente:
   - Hace llamadas repetidas a `receiveMessages`.
   - Gracias a `_USER_OFFSETS` en el servidor, cada usuario solo recibe los mensajes que aún no había visto.
4. El hilo principal del cliente gestiona la **entrada de texto** y llama a `sendMessage` para enviar mensajes nuevos.
5. Todos los mensajes se guardan en `_MESSAGE_HISTORY` en el servidor, compartido entre todos los clientes.
6. No hay separación por salas: todos los usuarios ven el mismo canal global.

---

## 6. Ventajas y desventajas del diseño

### 6.1. Ventajas

- **Uso de gRPC y Protobuf**:
  - Interfaz fuertemente tipada y definida en `.proto`.
  - Mensajes binarios eficientes y relativamente compactos.
  - Fácil generación de código para diferentes lenguajes.

- **Separación clara cliente-servidor**:
  - El cliente solo conoce la interfaz gRPC (métodos, mensajes).
  - La lógica de almacenamiento, formateo, etc. está encapsulada en el servidor.

- **Gestión sencilla del estado**:
  - `_MESSAGE_HISTORY` y `_USER_OFFSETS` proporcionan un mecanismo simple para enviar solo los mensajes nuevos a cada usuario.
  - No se necesita que el cliente envíe marcadores o IDs de último mensaje; el servidor lo gestiona por usuario.

- **Concurrencia controlada**:
  - Uso de `threading.Lock` evita corrupciones de datos en `_MESSAGE_HISTORY` y `_USER_OFFSETS`.
  - El servidor puede atender a varios clientes simultáneamente.

- **Cliente receptivo**:
  - Al usar un hilo separado para recibir mensajes, el usuario puede seguir escribiendo mientras el cliente actualiza el chat.
  - La interfaz de texto, aunque sencilla, es funcional.

- **Simplicidad de implementación**:
  - No se introducen bases de datos, ni colas de mensajes, ni autenticación.
  - Ideal para fines docentes y para entender el patrón RPC + streaming.

### 6.2. Desventajas y limitaciones

- **Sin persistencia**:
  - El historial solo vive en memoria.
  - Si se apaga el servidor, se pierden todos los mensajes.
  - No hay forma de recuperar conversaciones pasadas tras un reinicio.

- **Escalabilidad limitada**:
  - `_MESSAGE_HISTORY` crece indefinidamente en memoria.
  - A mayor número de mensajes y usuarios, mayor consumo de memoria y coste al hacer slices.
  - El modelo de offsets por usuario no es eficiente para miles de usuarios o un chat muy activo.

- **Modelo de “polling por bloques”**:
  - Aunque el servicio `receiveMessages` es streaming, en la práctica se usa como:
    - Cliente: llama periódicamente.
    - Servidor: devuelve solo los mensajes pendientes y cierra el stream.
  - No hay un stream realmente **continuo**, donde el servidor vaya enviando nuevos mensajes a medida que se generan en tiempo real sin nuevas llamadas.
  - Esto implica cierto retardo y uso adicional de recursos en cada reconexión.

- **Sin autenticación ni seguridad**:
  - El canal es `insecure`, sin TLS.
  - El nombre de usuario se confía totalmente al cliente (podría suplantar a otro).
  - Para un entorno real, haría falta:
    - TLS.
    - Algún mecanismo de autenticación/autorización.
    - Control de sesiones, etc.

- **Sin manejo avanzado de errores**:
  - El cliente reintenta ante errores, pero no distingue entre tipos de fallo (servidor caído, error de validación, etc.).
  - El servidor no envía códigos de error específicos salvo los que ponga gRPC por defecto.
---

## 7. Posibles mejoras

Algunas mejoras que se podrían plantear, manteniendo la base actual:

- **Persistencia**:
  - Guardar `_MESSAGE_HISTORY` en una base de datos ligera (SQLite, por ejemplo).
  - Recuperar mensajes al reiniciar el servidor.

- **Autenticación básica**:
  - Añadir un simple token compartido o un ID de sesión en los metadatos.
  - Al menos impedir cambios de username a mitad de sesión.

- **Salas de chat**:
  - Añadir un campo `room` o similar y mantener historiales separados.
  - Adaptar `_USER_OFFSETS` para que sea por `username` y por sala.
