import { Worker } from 'bullmq';
import { S3Client, GetObjectCommand, PutObjectCommand } from '@aws-sdk/client-s3';
import ffmpeg from 'fluent-ffmpeg';
import ffmpegInstaller from '@ffmpeg-installer/ffmpeg';
import { promises as fs } from 'fs';
import path from 'path';
import os from 'os';
import { Readable } from 'stream';

// Configura FFmpeg
ffmpeg.setFfmpegPath(ffmpegInstaller.path);

// --- Configuración de Cloudflare R2 ---
const R2_BUCKET = process.env.R2_BUCKET_NAME;
const R2_ENDPOINT = `https://<ACCOUNT_ID>.r2.cloudflarestorage.com`;

const s3Client = new S3Client({
  region: 'auto',
  endpoint: R2_ENDPOINT.replace('<ACCOUNT_ID>', process.env.R2_ACCOUNT_ID),
  credentials: {
    accessKeyId: process.env.R2_ACCESS_KEY_ID,
    secretAccessKey: process.env.R2_SECRET_ACCESS_KEY,
  },
});
// -------------------------------------

// Conecta a la cola de Redis
const connection = {
  host: new URL(process.env.REDIS_URL).hostname,
  port: new URL(process.env.REDIS_URL).port,
  password: new URL(process.env.REDIS_URL).password,
  // Aumentar el timeout para trabajos largos
  blockingConnectionTimeout: 60000 
};

// El procesador del trabajo
const processJob = async (job) => {
  const { videoKey } = job.data; // ej: "videos/mi-video-largo.mp4"
  console.log(`[JOB ${job.id}] Iniciando procesamiento para ${videoKey}`);

  const tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'ffmpeg-'));
  const inputPath = path.join(tempDir, 'input.mp4'); // El archivo de 1GB
  const outputPath = path.join(tempDir, 'chunks'); // Carpeta para los .opus
  await fs.mkdir(outputPath);

  try {
    // 1. Descargar el MP4 de 1GB desde R2
    console.log(`[JOB ${job.id}] Descargando ${videoKey} de R2...`);
    const getObject = new GetObjectCommand({ Bucket: R2_BUCKET, Key: videoKey });
    const response = await s3Client.send(getObject);
    
    // Escribir el stream al disco del worker
    const fileStream = fs.open(inputPath, 'w');
    await response.Body.pipeTo(new WritableStream({
      async write(chunk) {
        await (await fileStream).write(chunk);
      },
      async close() {
        await (await fileStream).close();
      }
    }));
    console.log(`[JOB ${job.id}] Descarga completa.`);

    // 2. Ejecutar FFmpeg (La receta del contexto)
    console.log(`[JOB ${job.id}] Iniciando FFmpeg...`);
    await new Promise((resolve, reject) => {
      ffmpeg(inputPath)
        .noVideo() // -vn
        .audioChannels(1) // -ac 1
        .audioCodec('libopus') // -c:a libopus
        .audioBitrate('32k') // -b:a 32k
        .audioFrequency(16000) // -ar 16000
        .outputOptions([
          '-f segment',
          '-segment_time 900', // 15 minutos (900s)
          '-reset_timestamps 1',
        ])
        .output(path.join(outputPath, 'chunk_%03d.opus'))
        .on('end', () => resolve())
        .on('progress', (progress) => {
          console.log(`[JOB ${job.id}] FFmpeg: ${progress.percent || 0}% procesado`);
          job.updateProgress(progress.percent || 0);
        })
        .on('error', (err) => reject(new Error(`FFmpeg error: ${err.message}`)))
        .run();
    });
    console.log(`[JOB ${job.id}] Procesamiento FFmpeg completado.`);

    // 3. Subir los fragmentos .opus de vuelta a R2
    const chunkFiles = await fs.readdir(outputPath);
    const uploadedUrls = [];
    const outputPrefix = path.dirname(videoKey) + '/chunks/' + path.basename(videoKey, '.mp4');

    for (const file of chunkFiles) {
      if (file.endsWith('.opus')) {
        const filePath = path.join(outputPath, file);
        const fileBuffer = await fs.readFile(filePath);
        const chunkKey = `${outputPrefix}/${file}`;

        const putObject = new PutObjectCommand({
          Bucket: R2_BUCKET,
          Key: chunkKey,
          Body: fileBuffer,
          ContentType: 'audio/opus'
        });
        await s3Client.send(putObject);
        
        const publicUrl = `https://<TU_DOMINIO_PUBLICO_DE_R2>/${chunkKey}`;
        uploadedUrls.push(publicUrl);
      }
    }
    console.log(`[JOB ${job.id}] Subida de ${uploadedUrls.length} fragmentos completada.`);
    
    // 4. Aquí enviarías las URLs a Whisper
    // ...
    // (Opcional) Notificar a tu frontend con un webhook que el trabajo terminó

  } catch (error) {
    console.error(`[JOB ${job.id}] Falló el flujo de trabajo:`, error);
    throw error; // BullMQ reintentará el trabajo si falla
  } finally {
    // 6. Limpiar el disco temporal del worker
    await fs.rm(tempDir, { recursive: true, force: true });
    console.log(`[JOB ${job.id}] Limpieza temporal completa.`);
  }
};

// Inicia el worker
console.log('Iniciando Background Worker...');
const worker = new Worker('video-processing', processJob, {
  connection,
  concurrency: 1, // Procesar solo 1 video a la vez (FFmpeg consume mucha CPU)
  limiter: { // Opcional: Limitar trabajos
    max: 5, // 5 trabajos
    duration: 60000 // por minuto
  }
});

worker.on('completed', (job) => {
  console.log(`[JOB ${job.id}] completado exitosamente.`);
});

worker.on('failed', (job, err) => {
  console.error(`[JOB ${job.id}] ha fallado con el error: ${err.message}`);
});