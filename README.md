# Blinds sales pipeline

A small data engineering project built with PySpark. It takes a messy file of blinds orders, cleans it, and answers two questions for a sales manager:

1. Which products make the most money?
2. How do sales change each month?

All the data is made up.

## Problems I found in the data

The file had 65 rows. Before changing anything, I checked it and found:

| Problem | How I fixed it |
|---|---|
| 5 duplicate orders | Removed them, which left 60 orders |
| 5 products spelled 20 different ways | Trimmed the spaces and fixed the capitals |
| 3 orders with no product | Marked them "Unknown" so the sales still count |
| 2 orders with no customer | Marked them "No name" |
| Prices with £ signs and commas | Removed them and changed the column to a decimal |
| 1 price that said "N/A" | Left it blank, because the real price isn't known |
| Every column saved as text | Changed them to numbers and dates |

## What I found

Total sales were £20,310.

| Product | Sales |
|---|---|
| Shutter | £12,000 |
| Wood | £2,790 |
| Roller | £1,840 |
| Venetian | £1,760 |
| Roman | £1,680 |
| Unknown | £240 |

Shutters made about 59% of the money from only 10 orders. Rollers had the most orders but a much lower price.

| Month | Sales |
|---|---|
| October 2026 | £6,175 |
| November 2026 | £7,075 |
| December 2026 | £7,060 |

Sales went up by £900 in November and stayed about the same in December.

The Roller total is slightly low, because one Roller order has no price.

## How I checked it

- The number of rows matches the number of different order IDs
- The product totals and the monthly totals both add up to £20,310
- I read the saved table back and checked the row count and column types

## Version 2: the star schema

In version 2 I split the one big table into four smaller ones, so each customer and product is written only once.

| Table | One row for each | Rows |
|---|---|---|
| `fact_sales` | Order | 60 |
| `dim_customer` | Customer | 10 |
| `dim_products` | Product | 7 |
| `dim_date` | Day, up to today | 92 on 31 December 2026 |

**Decisions I made**

- 5 orders had no matching customer or product. I added an "Unknown" row to both lists, so these sales (£630) are not lost
- The orders only have customer names, so I used the name once to look up the ID, and only the ID after that
- `dim_date` has every day, even days with no sales, so a missing day is easy to see
- I kept the city on the order, so old sales stay in the right city if a customer moves

**What it showed**

| Customer type | Orders | Sales |
|---|---|---|
| Retail | 38 | £10,575 |
| Trade | 20 | £9,345 |
| Unknown | 2 | £390 |

Retail brings in slightly more money, but a trade order is worth much more: about £470, compared with about £280 for retail.

After building it, I checked that there were still 60 orders, £20,310 in sales, and no order without an ID.

## Version 3: it runs by itself every night

In versions 1 and 2, I had to run every step by hand. In version 3, `pipeline.py` does it. Each night it looks for a new file, cleans it, checks it, updates the tables and writes down what it did.

```
bronze (as it arrived)  ->  silver (clean)  ->  gold (star schema)
```

**The problems, and how I solved them**

| Problem | Solution |
|---|---|
| A new file can overwrite the old one | Each delivery gets its own dated folder in bronze, and bronze is never changed |
| The pipeline doesn't know which files are new | A bookmark file lists every folder already loaded |
| A new file has new orders and corrections to old ones | An upsert: new orders are added, known orders are replaced |
| A broken file could put wrong numbers in the reports | Checks stop the run before anything reaches the reports |
| It can fail when nobody is watching | It tries 3 times and writes everything in a log |
| Somebody has to press Run | A timer (Windows Task Scheduler) starts it every night |

**Decisions I made**

- The bookmark is a list of folders, not just the last date. If a file arrives late, a date would skip it without any warning
- The bookmark is updated last. If the run crashes halfway, the file is loaded again the next night, and the upsert makes that safe
- Folders use the date a file arrived. Reports use the date of the order

**How I tested it**

| File | What was in it | Orders after | Total sales |
|---|---|---|---|
| 30 December | The first 65 messy rows | 60 | £20,310 |
| 31 December | 5 new orders, 2 corrections, 1 duplicate | 65 | £22,095 |
| 1 January | 4 new orders, 1 correction, 1 duplicate | 69 | £22,865 |

- I ran it again with nothing new, and it changed nothing
- I put the same order in twice on purpose, and the checks stopped it

**What it doesn't do yet**

- If an older file arrives late and has an order that was corrected since, the older version would replace the newer one
- The log has to be read. It doesn't send a message when a run fails

## How to run it

**The notebooks, in Google Colab**

1. Open `01_clean_orders.ipynb`, `02_star_schema.ipynb` or `03_pipeline.ipynb`
2. Upload the CSV files to the files panel. Version 1 needs `orders_messy.csv`, version 2 also needs `customers.csv` and `products.csv`, and version 3 needs all five
3. Click Runtime, then Run all

**The pipeline, on Linux or WSL**

It needs Python, Java 21 and PySpark.

1. Put each file in its bronze folder: `bronze/orders/2026-12-30/orders.csv`, `bronze/customers/2026-12-30/customers.csv` and `bronze/products/2026-12-30/products.csv`
2. Run `python pipeline.py`
3. Read `pipeline.log` to see what happened

## Tools

Python, PySpark, Parquet, Google Colab, Linux (WSL), Windows Task Scheduler
