import express from "express";
import { Kafka } from "kafkajs";
import client from "prom-client";

// ---- Prometheus ----
const register = new client.Registry();
client.collectDefaultMetrics({ register });

const cdcOps = new client.Counter({
  name: "cdc_events_total",
  help: "CDC events processed",
  labelNames: ["table", "op"], 
});
register.registerMetric(cdcOps);

// ---- HTTP /metrics ----
const app = express();
app.get("/metrics", async (_req, res) => {
  res.set("Content-Type", register.contentType);
  res.end(await register.metrics());
});
const PORT = process.env.PORT || 9100;
app.listen(PORT, () => console.log(`metrics on :${PORT}/metrics`));

// ---- Kafka consumer ----
const kafkaBrokers = (process.env.KAFKA_BROKERS || "kafka:9092").split(",");
const topic = process.env.KAFKA_TOPIC || "tidb_cdc_orders";
const groupId = process.env.KAFKA_GROUP || "cdc-monitor-group";

const kafka = new Kafka({ brokers: kafkaBrokers });
const consumer = kafka.consumer({ groupId });

const start = async () => {
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        // TiCDC canal-json: one JSON per line
        const evt = JSON.parse(message.value.toString("utf8"));

        // Determine labels
        const table = evt.table || "unknown";
        const op = (evt.type || "UNKNOWN").toUpperCase();

        // Increment metric
        cdcOps.inc({ table, op: op });

        // Log the raw event so logs collectors can ship it
        // Keep it single-line JSON for easy ingestion
        console.log(JSON.stringify({
          ts: Date.now(),
          source: "ticdc",
          table,
          op,
          database: evt.database,
          key: evt.pkNames,
          data: evt.data,
          old: evt.old
        }));
      } catch (e) {
        console.error(`bad message: ${e.message}`, { raw: message.value?.toString() });
      }
    },
  });
};

start().catch(err => {
  console.error("consumer failed to start", err);
  process.exit(1);
});
