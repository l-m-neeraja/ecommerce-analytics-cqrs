import express from 'express';
import pkg from 'pg';
const { Pool } = pkg;
import amqp from 'amqplib';
import { v4 as uuidv4 } from 'uuid';

const app = express();
app.use(express.json());

const pool = new Pool({
  connectionString: process.env.DATABASE_URL
});

let amqpConn = null;
let amqpChannel = null;

async function setupRabbitMQ() {
    try {
        amqpConn = await amqp.connect(process.env.BROKER_URL);
        amqpChannel = await amqpConn.createChannel();
        await amqpChannel.assertExchange('events', 'fanout', { durable: true });
        console.log("Connected to RabbitMQ in Command Service");
    } catch (e) {
        console.error("RabbitMQ connection failed, retrying...", e);
        setTimeout(setupRabbitMQ, 5000);
    }
}
setupRabbitMQ();

// Background process: Polling publisher from Outbox outbox
async function runOutboxPublisher() {
    try {
        const result = await pool.query(`
            SELECT * FROM outbox WHERE published_at IS NULL ORDER BY created_at ASC LIMIT 50
        `);
        for (let row of result.rows) {
            if (amqpChannel) {
                const published = amqpChannel.publish('events', row.topic, Buffer.from(JSON.stringify(row.payload)));
                if (published) {
                    await pool.query('UPDATE outbox SET published_at = NOW() WHERE id = $1', [row.id]);
                }
            }
        }
    } catch(e) {
        console.error("Error in outbox publisher:", e);
    }
    setTimeout(runOutboxPublisher, 2000); // poll every 2s
}
runOutboxPublisher();

app.get('/health', (req, res) => res.send('OK'));

app.post('/api/products', async (req, res) => {
    const { name, category, price, stock } = req.body;
    let client = await pool.connect();
    try {
        await client.query('BEGIN');
        
        const result = await client.query(
            'INSERT INTO products (name, category, price, stock) VALUES ($1, $2, $3, $4) RETURNING id',
            [name, category, price, stock]
        );
        const productId = Number(result.rows[0].id);

        const eventPayload = {
            eventId: uuidv4(),
            eventType: 'ProductCreated',
            productId,
            name, category, price, stock,
            timestamp: new Date().toISOString()
        };
        
        await client.query(
            'INSERT INTO outbox (id, topic, payload) VALUES ($1, $2, $3)',
            [eventPayload.eventId, 'product-events', eventPayload]
        );

        await client.query('COMMIT');
        res.status(201).json({ productId });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error(err);
        res.status(500).json({ error: 'Internal Server Error' });
    } finally {
        client.release();
    }
});

app.post('/api/orders', async (req, res) => {
    const { customerId, items } = req.body;
    let client = await pool.connect();
    try {
        await client.query('BEGIN');
        
        let total = 0;
        for (let item of items) {
            total += Number(item.price) * Number(item.quantity);
        }

        const orderResult = await client.query(
            'INSERT INTO orders (customer_id, total, status) VALUES ($1, $2, $3) RETURNING id',
            [customerId, total, 'CREATED']
        );
        const orderId = Number(orderResult.rows[0].id);

        for (let item of items) {
            await client.query(
                'INSERT INTO order_items (order_id, product_id, quantity, price) VALUES ($1, $2, $3, $4)',
                [orderId, Number(item.productId), Number(item.quantity), Number(item.price)]
            );
        }

        const eventPayload = {
            eventId: uuidv4(),
            eventType: 'OrderCreated',
            orderId,
            customerId,
            items,
            total,
            timestamp: new Date().toISOString()
        };
        
        await client.query(
            'INSERT INTO outbox (id, topic, payload) VALUES ($1, $2, $3)',
            [eventPayload.eventId, 'order-events', eventPayload]
        );

        await client.query('COMMIT');
        res.status(201).json({ orderId });
    } catch (err) {
        await client.query('ROLLBACK');
        console.error(err);
        res.status(500).json({ error: 'Internal Server Error' });
    } finally {
        client.release();
    }
});

const PORT = process.env.PORT || 8080;
app.listen(PORT, () => console.log(`Command Service running on port ${PORT}`));
