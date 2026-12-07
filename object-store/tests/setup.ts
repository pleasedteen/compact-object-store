// Test process setup: enable the local fault-injection fixture (it is a no-op
// unless this env var is set, and is never enabled in production startup).
process.env.FAULT_INJECTION = "1";
