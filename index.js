// event-driven-ecommerce-single.js
import express from 'express';
import { v4 as uuidv4 } from 'uuid';
import bodyParser from 'body-parser';
import EventEmitter from 'events';

const app = express();
app.use(bodyParser.json());
const PORT = 3000;

// --- Event Bus to simulate Kafka ---
class EventBus extends EventEmitter {}
const eventBus = new EventBus();

// --- In-memory DB to simulate MongoDB ---
const ordersDB = {};

// --- Idempotency store ---
const processedEvents = new Set();

// --- Helper: publish event ---
function publishEvent(topic, event) {
  console.log(`[Event Published] ${topic}:`, event);
  eventBus.emit(topic, event);
}

// --- Services ---
// 1. Order Service
app.post('/orders', (req, res) => {
  const { userId, items } = req.body;
  const orderId = uuidv4();
  const eventId = uuidv4();
  const event = {
    eventId,
    orderId,
    userId,
    items,
    status: 'OrderCreated',
    timestamp: new Date().toISOString(),
  };
  ordersDB[orderId] = { orderId, userId, items, status: 'Created', events: [event] };
  publishEvent('order.events', event);
  res.json({ orderId, message: 'Order Created' });
});

// 2. Inventory Service
eventBus.on('order.events', (event) => {
  if (processedEvents.has(event.eventId)) return;
  processedEvents.add(event.eventId);

  // Simulate success/fail
  const success = Math.random() > 0.1;
  const status = success ? 'InventoryReserved' : 'InventoryFailed';
  const invEvent = { ...event, status, timestamp: new Date().toISOString(), eventId: uuidv4() };
  if (ordersDB[event.orderId]) ordersDB[event.orderId].events.push(invEvent);
  publishEvent('inventory.events', invEvent);
});

// 3. Payment Service
eventBus.on('inventory.events', (event) => {
  if (event.status !== 'InventoryReserved') return;

  const success = Math.random() > 0.1;
  const status = success ? 'PaymentAuthorized' : 'PaymentFailed';
  const payEvent = { ...event, status, timestamp: new Date().toISOString(), eventId: uuidv4() };
  if (ordersDB[event.orderId]) ordersDB[event.orderId].events.push(payEvent);
  publishEvent('payment.events', payEvent);
});

// 4. Shipping Service
eventBus.on('payment.events', (event) => {
  if (event.status !== 'PaymentAuthorized') return;

  const shipEvent = { ...event, status: 'OrderShipped', timestamp: new Date().toISOString(), eventId: uuidv4() };
  if (ordersDB[event.orderId]) ordersDB[event.orderId].events.push(shipEvent);
  publishEvent('shipping.events', shipEvent);
});

// --- Dashboard SSE ---
app.get('/orders/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.flushHeaders();

  const sendEvent = (event) => res.write(`data: ${JSON.stringify(event)}\n\n`);
  ['order.events', 'inventory.events', 'payment.events', 'shipping.events'].forEach(topic => {
    eventBus.on(topic, sendEvent);
  });

  req.on('close', () => {
    console.log('SSE connection closed');
    ['order.events', 'inventory.events', 'payment.events', 'shipping.events'].forEach(topic => {
      eventBus.removeListener(topic, sendEvent);
    });
  });
});

// --- Simple order list endpoint ---
app.get('/orders', (req, res) => res.json(Object.values(ordersDB)));

// --- Start server ---
app.listen(PORT, () => console.log(`Event-driven E-commerce pipeline running on http://localhost:${PORT}`));
