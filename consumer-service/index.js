import pkg from 'pg';
const { Pool } = pkg;
import amqp from 'amqplib';

const pool = new Pool({
  connectionString: process.env.DATABASE_URL
});

async function processOrderCreated(client, payload) {
    const { orderId, customerId, items, total, timestamp } = payload;
    
    for (let item of items) {
        // update product_sales_view
        await client.query(`
            INSERT INTO product_sales_view (product_id, total_quantity_sold, total_revenue, order_count)
            VALUES ($1, $2, $3, 1)
            ON CONFLICT (product_id) DO UPDATE SET
            total_quantity_sold = product_sales_view.total_quantity_sold + EXCLUDED.total_quantity_sold,
            total_revenue = product_sales_view.total_revenue + EXCLUDED.total_revenue,
            order_count = product_sales_view.order_count + 1
        `, [item.productId, item.quantity, Number(item.price) * item.quantity]);

        // get category
        const prodRes = await client.query('SELECT category FROM products WHERE id = $1', [item.productId]);
        if (prodRes.rows.length > 0) {
            const category = prodRes.rows[0].category;
            // update category_metrics_view
            await client.query(`
                INSERT INTO category_metrics_view (category_name, total_revenue, total_orders)
                VALUES ($1, $2, 1)
                ON CONFLICT (category_name) DO UPDATE SET
                total_revenue = category_metrics_view.total_revenue + EXCLUDED.total_revenue,
                total_orders = category_metrics_view.total_orders + 1
            `, [category, Number(item.price) * item.quantity]);
        }
    }

    // update customer_ltv_view
    await client.query(`
        INSERT INTO customer_ltv_view (customer_id, total_spent, order_count, last_order_date)
        VALUES ($1, $2, 1, $3)
        ON CONFLICT (customer_id) DO UPDATE SET
        total_spent = customer_ltv_view.total_spent + EXCLUDED.total_spent,
        order_count = customer_ltv_view.order_count + 1,
        last_order_date = GREATEST(customer_ltv_view.last_order_date, EXCLUDED.last_order_date)
    `, [customerId, total, timestamp]);

    // update hourly_sales_view (truncate timestamp to hour)
    const hourTimestamp = new Date(timestamp);
    hourTimestamp.setMinutes(0, 0, 0);
    
    await client.query(`
        INSERT INTO hourly_sales_view (hour_timestamp, total_orders, total_revenue)
        VALUES ($1, 1, $2)
        ON CONFLICT (hour_timestamp) DO UPDATE SET
        total_orders = hourly_sales_view.total_orders + 1,
        total_revenue = hourly_sales_view.total_revenue + EXCLUDED.total_revenue
    `, [hourTimestamp.toISOString(), total]);
}

async function start() {
    try {
        const conn = await amqp.connect(process.env.BROKER_URL);
        const channel = await conn.createChannel();
        
        await channel.assertExchange('events', 'fanout', { durable: true });
        
        const q = await channel.assertQueue('analytics_q', { durable: true });
        await channel.bindQueue(q.queue, 'events', '');
        
        console.log("Consumer Service connected to RabbitMQ");

        channel.consume(q.queue, async (msg) => {
            if (msg !== null) {
                const payloadStr = msg.content.toString();
                const payload = JSON.parse(payloadStr);
                
                let client = await pool.connect();
                try {
                    await client.query('BEGIN');
                    // Idempotency check
                    const check = await client.query('SELECT 1 FROM processed_events WHERE event_id = $1', [payload.eventId]);
                    
                    if (check.rows.length === 0) {
                        if (payload.eventType === 'OrderCreated') {
                            await processOrderCreated(client, payload);
                        }
                        
                        await client.query('INSERT INTO processed_events (event_id) VALUES ($1)', [payload.eventId]);
                    }

                    await client.query('COMMIT');
                    channel.ack(msg);
                } catch (e) {
                    await client.query('ROLLBACK');
                    console.error("Error processing message", e);
                    channel.nack(msg);
                } finally {
                    client.release();
                }
            }
        });
    } catch(e) {
        console.error("Consumer connection failed, retrying...", e);
        setTimeout(start, 5000);
    }
}

start();
