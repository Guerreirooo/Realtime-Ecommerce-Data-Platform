{% docs __overview__ %}

# Real-Time E-commerce Data Platform

dbt models on top of the events that the Data Lake (Silver layer) loaded into PostgreSQL.

* `raw`: the loaded events, untouched.
* `staging`: one clean model per kind of event.
* `intermediate`: the life cycle of each order.
* `marts`: the tables used by the API and the dashboard.

{% enddocs %}

{% docs order_status %}

Where an order is in its life, from the first rule that applies:

| Status | Meaning |
|---|---|
| `cancelled` | The order was cancelled (even if it had been paid). |
| `created` | Created, not paid yet. |
| `paid` | Paid and not refunded. |
| `partially_refunded` | Paid, and less than the paid amount was given back. |
| `refunded` | Paid, and the whole amount (or more) was given back. |

{% enddocs %}