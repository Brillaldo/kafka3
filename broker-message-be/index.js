const express = require('express');
const { Kafka } = require('kafkajs');
const nodemailer = require('nodemailer');
const low = require('lowdb');
const FileSync = require('lowdb/adapters/FileSync');

const app = express();
app.use(express.json());

// Persistencia Simple (Base de Datos en archivo JSON para facilidad)
const adapter = new FileSync('db.json');
const db = low(adapter);
db.defaults({ retry_jobs: [] }).write();

// Configuración Kafka
const kafka = new Kafka({
  clientId: 'broker-message-be',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'retry-group' });

// PASO B: Configuración de Correo (Simulado)
const transporter = nodemailer.createTransport({
    host: 'smtp.ethereal.email',
    port: 587,
    auth: {
        user: 'mock@ethereal.email',
        pass: 'mock-pass'
    }
});

// Lógica de Reintento (Chain of Responsibility)
async function processRetryJob(job) {
    console.log(`\n[SCHEDULER] Procesando Job ${job.id} - Tipo: ${job.jobType}`);
    
    try {
        // PASO A: Re-intento del endpoint original (Simulado)
        if (job.status.stepA !== 'SUCCESS') {
            const successA = Math.random() > 0.3; // 70% de éxito
            if (!successA) throw new Error('Fallo en PASO A: Re-intento de endpoint');
            job.status.stepA = 'SUCCESS';
            console.log(`   ✅ PASO A: Éxito`);
        }

        // PASO B: Notificación de éxito
        if (job.sendEmail && job.status.stepB !== 'SUCCESS') {
            console.log(`   📧 PASO B: Enviando correo de éxito...`);
            job.status.stepB = 'SUCCESS';
        }

        // PASO C: Actualización de estado en DB
        if (job.updateRetryJobs) {
            job.overallStatus = 'SUCCESS';
            job.status.stepC = 'SUCCESS';
            console.log(`   🏁 PASO C: Job completado con éxito.`);
        }

    } catch (error) {
        console.error(`   ❌ Error: ${error.message}`);
        job.retryCount++;
        job.lastError = error.message;

        if (job.retryCount >= job.maxRetries) {
            job.overallStatus = 'FAILED';
            console.log(`   🚫 Job fallido tras ${job.maxRetries} intentos. Enviando alerta...`);
        }
    }
    
    db.get('retry_jobs').find({ id: job.id }).assign(job).write();
}

// Scheduler: Cada 10 segundos
setInterval(() => {
    const pendingJobs = db.get('retry_jobs')
        .filter({ overallStatus: 'PENDING' })
        .value();
    
    if (pendingJobs.length > 0) {
        pendingJobs.forEach(processRetryJob);
    }
}, 10000);

// Endpoint para recibir reintentos (POSTMAN)
app.post('/api/kafka/retry/enviar', async (req, res) => {
    const payload = req.body;
    const newJob = {
        id: Date.now().toString(),
        ...payload,
        retryCount: 0,
        overallStatus: 'PENDING',
        status: { stepA: 'PENDING', stepB: 'PENDING', stepC: 'PENDING' }
    };

    db.get('retry_jobs').push(newJob).write();
    
    // También lo enviamos a Kafka para cumplir con el requisito de infraestructura
    await producer.connect();
    await producer.send({
        topic: 'payments_retry_jobs',
        messages: [{ value: JSON.stringify(newJob) }]
    });

    res.status(202).json({ message: 'Job registrado y enviado a Kafka', jobId: newJob.id });
});

// Inicio del servidor
const PORT = 3000;
app.listen(PORT, async () => {
    console.log(`🚀 Microservicio broker-message-be corriendo en http://localhost:${PORT}`);
    await producer.connect();
    console.log('📡 Kafka Producer conectado');
});
