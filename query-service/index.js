import express from 'express';
import pkg from 'pg';
const { Pool } = pkg;

const app = express();

const pool = new Pool({
  connectionString: process.env.DATABASE_URL
});

app.get('/health', (req, res) => res.send('OK'));

app.get('/api/analytics/products/:productId/sales', async (req, res) => {
    try {
        const result = await pool.query(
            'SELECT product_id as "productId", total_quantity_sold as "totalQuantitySold", total_revenue as "totalRevenue", order_count as "orderCount" FROM product_sales_view WHERE product_id = $1',
            [req.params.productId]
        );
        if (result.rows.length === 0) {
            return res.json({
                productId: Number(req.params.productId),
                totalQuantitySold: 0,
                totalRevenue: 0,
                orderCount: 0
            });
        }
        
        const row = result.rows[0];
        res.json({
            productId: Number(row.productId),
            totalQuantitySold: Number(row.totalQuantitySold),
            totalRevenue: Number(row.totalRevenue),
            orderCount: Number(row.orderCount)
        });
    } catch (e) {
        console.error(e);
        res.status(500).json({ error: "Internal Error" });
    }
});

app.get('/api/analytics/categories/:category/revenue', async (req, res) => {
    try {
        const result = await pool.query(
            'SELECT category_name as "category", total_revenue as "totalRevenue", total_orders as "totalOrders" FROM category_metrics_view WHERE category_name = $1',
            [req.params.category]
        );
        if (result.rows.length === 0) {
            return res.json({
                category: req.params.category,
                totalRevenue: 0,
                totalOrders: 0
            });
        }
        res.json({
            category: result.rows[0].category,
            totalRevenue: Number(result.rows[0].totalRevenue),
            totalOrders: Number(result.rows[0].totalOrders)
        });
    } catch (e) {
        console.error(e);
        res.status(500).json({ error: "Internal Error" });
    }
});

app.get('/api/analytics/customers/:customerId/lifetime-value', async (req, res) => {
    try {
        const result = await pool.query(
            'SELECT customer_id as "customerId", total_spent as "totalSpent", order_count as "orderCount", last_order_date as "lastOrderDate" FROM customer_ltv_view WHERE customer_id = $1',
            [req.params.customerId]
        );
        if (result.rows.length === 0) {
            return res.json({
                customerId: Number(req.params.customerId),
                totalSpent: 0,
                orderCount: 0,
                lastOrderDate: null
            });
        }
        res.json({
            customerId: Number(result.rows[0].customerId),
            totalSpent: Number(result.rows[0].totalSpent),
            orderCount: Number(result.rows[0].orderCount),
            lastOrderDate: result.rows[0].lastOrderDate ? new Date(result.rows[0].lastOrderDate).toISOString() : null
        });
    } catch (e) {
        console.error(e);
        res.status(500).json({ error: "Internal Error" });
    }
});

app.get('/api/analytics/sync-status', async (req, res) => {
    try {
        const writeRes = await pool.query('SELECT MAX(created_at) as max_write FROM outbox');
        const readRes = await pool.query('SELECT MAX(processed_at) as max_read FROM processed_events');
        
        const lastWrite = writeRes.rows[0].max_write ? new Date(writeRes.rows[0].max_write) : null;
        const lastProcessedEventTimestamp = readRes.rows[0].max_read ? new Date(readRes.rows[0].max_read).toISOString() : null;
        
        let lagSeconds = 0;
        if (lastWrite && readRes.rows[0].max_read) {
            lagSeconds = (lastWrite - new Date(readRes.rows[0].max_read)) / 1000.0;
            if (lagSeconds < 0) lagSeconds = 0;
        }

        res.json({
            lastProcessedEventTimestamp,
            lagSeconds
        });
    } catch (e) {
        console.error(e);
        res.status(500).json({ error: "Internal Error" });
    }
});

const PORT = process.env.PORT || 8081;
app.listen(PORT, () => console.log(`Query Service running on port ${PORT}`));
