import express from 'express';
import { Queue } from 'bullmq';

const app = express();
app.use(express.json());

// Conecta a la cola de Redis que Render nos provee
const connection = {
  host: new URL(process.env.REDIS_URL).hostname,
  port: new URL(process.env.REDIS_URL).port,
  password: new URL(process.env.REDIS_URL).password,
};

const videoQueue = new Queue('video-processing', { connection });

// El endpoint que tu Next.js llamará
app.post('/process-video', async (req, res) => {
  const { videoKey } = req.body; // ej: "videos/mi-video-largo.mp4"
  const { authorization } = req.headers;

  // Simple protección con secreto
  if (authorization !== `Bearer ${process.env.AUTH_SECRET}`) {
    return res.status(401).send('Unauthorized');
  }

  if (!videoKey) {
    return res.status(400).send('Missing videoKey');
  }

  try {
    // Añade el trabajo a la cola
    await videoQueue.add('transcribe', { videoKey });

    // Responde INMEDIATAMENTE
    console.log(`Job encolado para ${videoKey}`);
    res.status(202).send({ message: 'Video processing job accepted.' });
  } catch (error) {
    console.error('Error al encolar el trabajo:', error);
    res.status(500).send('Error encolando el trabajo');
  }
});

const PORT = process.env.PORT || 3001;
app.listen(PORT, () => {
  console.log(`API de trabajos de video escuchando en el puerto ${PORT}`);
  console.log('Recuerda tu auth secret:', process.env.AUTH_SECRET);
});