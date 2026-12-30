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

## How to run it

1. Open `01_clean_orders.ipynb` in Google Colab
2. Upload `orders_messy.csv` to the files panel
3. Click Runtime, then Run all

## Tools

Python, PySpark, Parquet, Google Colab

## What's next

- **Version 2:** add customer and product tables and build a star schema
- **Version 3:** move it to Microsoft Fabric, load only new orders each night, and build a Power BI report
