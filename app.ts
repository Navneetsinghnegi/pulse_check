import express, {type Request, type Response} from 'express';
import os, { freemem } from 'os';
import { Kafka } from 'kafkajs';
import Metric from './models/Metric.js';
import mongoose from 'mongoose';

const app = express();
const PORT : number = 3000;

const MONGO_URI = 'mongodb://localhost:27017/monitoring_db';

mongoose.connect(MONGO_URI)
  .then(() => console.log("🍃 Connected to MongoDB"))
  .catch(err => console.error("❌ MongoDB connection error:", err));




app.get("/",(req:Request, res:Response)=>{
    res.send('Performance Monitor API is Running with TypeScript');
})

const kafka = new Kafka({
  clientId: 'system-monitor',
  brokers: ['localhost:9092'],
})


/* Kafka Producer */
const producer = kafka.producer()

const runProducer = async ()=>{
    await producer.connect();
    console.log("Kafka producer connected");
}

runProducer();
let previousCPUStats = os.cpus().map(cpu=>cpu.times);
let currentCPUUsage : string = "0.00";
const calculateAndSendMetrics = async ()=>{
         const currentCPUStats = os.cpus().map(cpu=> cpu.times);

        let totalDelta = 0;
        let idleDelta = 0;

        currentCPUStats.forEach((current,i)=>{
            const prev = previousCPUStats[i];

            if(!prev) return;

            const prevTotal = Object.values(prev).reduce((a,b)=>a+b,0);
            const currentTotal = Object.values(current).reduce((a,b)=>a+b,0);

            totalDelta += (currentTotal-prevTotal);
            idleDelta +=(current.idle - prev.idle);
        });
        previousCPUStats = currentCPUStats;
            const usage = totalDelta === 0 ? 0 : 100 * (1 - idleDelta / totalDelta);
            currentCPUUsage = usage.toFixed(2);

            
        
        const metrics = {
            cpu: currentCPUUsage,
            freeMem: (os.freemem() / (1024 ** 3)).toFixed(2),
            totalMem: (os.totalmem() / (1024 ** 3)).toFixed(2),
            timestamp: new Date().toISOString()
        };
        console.log("📤 Attempting to send metrics...");
        try{
            await producer.send({
                topic: 'system-metrics',
                messages: [
                    {value: JSON.stringify(metrics)},
                ],
            });
            console.log("🚀 Metrics sent to Kafka successfully!");
        }
        catch(err){
            console.error("Failed to send to kafka",err);
        }
    
};

setInterval(calculateAndSendMetrics,1000);

/* Kafka Consumer  */

const consumer = kafka.consumer({ groupId: 'metrics-group' })
let metricsBuffer : any[] = [];

const runConsumer = async()=>{
    await consumer.connect();
    console.log("kafka consumer connected")
    await consumer.subscribe({ topic: 'system-metrics', fromBeginning: true })

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {

           if(message.value){
            const metrics = JSON.parse(message.value.toString());

            console.log("consumer received metrics from kafka:", metrics);
            metricsBuffer.push(metrics);
            console.log(`Added to buffer, current size:${metricsBuffer.length}`);
           }
        },
    });
};

runConsumer();

const flushToDb = async()=>{
    if(metricsBuffer.length===0) return;

    const dataToSave = [...metricsBuffer];
    metricsBuffer = [];

    try{
        await Metric.insertMany(dataToSave);
        console.log(`Successfully flushed ${dataToSave.length} records to MongoDB`);
    }catch(err){
        console.log("Failed to flush to MongoDB",err);
    }
};

setInterval(flushToDb,30000);










app.listen(PORT, ()=>{
    console.log(`Server is running on ${PORT}`);
})

