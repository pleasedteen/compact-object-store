#!/usr/bin/env node
import { startServer } from "./http.js";

const dataDir = process.env.OBJECT_STORE_DIR ?? "./data";
const port = Number(process.env.PORT ?? 8080);

const running = await startServer(dataDir, port);
console.log(`object store listening on http://127.0.0.1:${running.port}  data=${dataDir}`);

let shuttingDown = false;
const shutdown = async (sig: string): Promise<void> => {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`received ${sig}, shutting down...`);
  await running.close().catch(() => {});
  process.exit(0);
};
process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
