# RPC-Based-chat

## Requisitos previos

- Python 3.10+ instalado y accesible en el PATH
- `pip` instalado

## Crear y activar un entorno virtual (venv)

Desde la raíz del proyecto (`P3/`):

```bash
# Crear el entorno virtual (solo una vez)
python -m venv .venv

# Activar el entorno virtual en Windows (PowerShell)
.venv\\Scripts\\Activate.ps1

# Activar el entorno virtual en Windows (cmd)
.venv\\Scripts\\activate.bat

# Si usas bash en Windows (Git Bash, WSL, etc.)
source .venv/bin/activate  # o equivalente en tu entorno
```

Para desactivar el entorno virtual:

```bash
deactivate
```

## Instalar dependencias

Con el entorno virtual activado, ejecuta:

```bash
pip install -r requirements.txt
```

## Cómo ejecutar el servidor

Sitúate en la raíz del proyecto (`P3/`) y ejecuta:

```bash
python -m server.main
```

Deja este proceso corriendo mientras usas el cliente.

## Cómo ejecutar el cliente

En otra terminal, también desde la raíz del proyecto (`P3/`):

```bash
python -m client.main
```

Asegúrate de tener el entorno virtual activado en ambas terminales antes de ejecutar estos comandos.

