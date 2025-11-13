# Usa una imagen de Node que tenga FFmpeg
# O puedes usar una imagen base de Node y añadir FFmpeg manualmente
# Esta imagen de `linuxserver.io` es una base sólida con Node.js y FFmpeg
FROM lscr.io/linuxserver/ffmpeg:6.1-node20

# Establece el directorio de trabajo
WORKDIR /app

# Copia el package.json e instala las dependencias
COPY package.json package-lock.json* ./
RUN npm install --omit=dev

# Copia el resto del código de la aplicación
COPY . .

# El startCommand en render.yaml se encargará de ejecutar "node worker.js"