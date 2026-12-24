# What the data says

Findings from the Gold layer after the full Azure run on Dec 23, 2026. Money is in Canadian dollars, translated from pounds at the Bank of Canada monthly average rate ([decision 13](decisions.md)). The period is Dec 1, 2009 to Dec 9, 2011, with C$30.2M of net product revenue. Every number comes from a query in [`sql/insights.sql`](../sql/insights.sql).

## Summary for the business

| # | Finding | Number | What I would do |
|---|---|---|---|
| 1 | A small group of customers carries the business | 27% of customers bring in 71% of customer spend (C$18.6M) | Give the 1,576 "Champions" an account manager and early access to the autumn range |
| 2 | Most new customers buy once and leave | 21% buy again the next month; those who do spend 4.1x more in their first year | Make the second order the main marketing goal for new customers |
| 3 | Some valuable customers have gone quiet | 423 "At risk" customers, C$726K lifetime spend, last order about a year ago | Run a win-back campaign on this list first: it is small and already proven to buy |
| 4 | Revenue is very seasonal | September to November is 37% of the year; November is 2.6x February | Lock in stock and temporary staff by August |
| 5 | A few products drive sales | 20% of 4,738 products make 78% of gross sales | Protect stock of the top products; review the long tail before reordering |
| 6 | Cancellations are steady, not rising | 2.5% (2010) and 2.3% (2011) once two keying mistakes are removed | No action on cancellations; add a check for very large order lines (done) |
| 7 | One in seven dollars has no customer attached | C$4.1M (13.6%) is guest checkout | Offer a reason to sign up at checkout so these buyers can be reached |
| 8 | Next year looks like this year | C$14.8M forecast for Dec 2011 to Nov 2012 (range C$13.2M to C$16.4M) | Budget on a flat year; plan upside only if the second-order goal in row 2 is met |

## 1. Revenue is concentrated in a small group of customers

| Segment | Customers | Share of customers | Spend (C$) | Share of spend | Avg days since last order |
|---|---|---|---|---|---|
| Champions | 1,576 | 26.9% | 18.58M | 71.1% | 21 |
| Loyal | 764 | 13.1% | 3.99M | 15.3% | 191 |
| Needs attention | 1,171 | 20.0% | 1.56M | 6.0% | 75 |
| Lost | 1,630 | 27.9% | 1.08M | 4.1% | 454 |
| At risk | 423 | 7.2% | 0.73M | 2.8% | 374 |
| New or occasional | 288 | 4.9% | 0.18M | 0.7% | 34 |

The top 10% of customers alone bring in 63% of the C$26.1M spent by known customers. Losing even a handful of Champions would show up in the monthly numbers.

Segments use RFM scores: recency, frequency and spend, each split into five equal groups.

## 2. The second order is where customers are won or lost

On average, 21% of a month's new customers buy again the next month. About 18% are still buying a year later, so most of the drop happens straight after the first order.

| | Customers | Average spend in first 12 months |
|---|---|---|
| Came back the next month | 1,178 | C$7,499 |
| Did not | 3,166 | C$1,827 |

The shop gains about 204 new customers a month. If 5 more of every 100 came back the next month, and they spent like the customers who already do, that would be about 10 extra repeat customers a month, worth roughly **C$0.7M a year**.

This is an estimate, not a promise: customers who come back may differ from those who do not in ways a campaign cannot change. A test (a promotion offered to half of each month's new customers) would measure the real effect before any money is spent at scale.

## 3. A short win-back list

423 customers used to order often but have not ordered for about a year (374 days on average). Together they have spent C$726K. They are a cheaper target than new customers because they already know the shop.

## 4. Plan for autumn

September to November brought in 37% of 2010 net revenue. November alone (C$2.25M) was 2.6 times February (C$0.87M). Stock, warehouse staff and cash need to be in place before September.

## 5. A few products matter most

The top 20% of the 4,738 products make 78% of gross sales. Running out of one of them costs far more than running out of a long-tail item.

## 6. Cancellations: the first number was misleading

The raw data suggested cancellations were getting worse (2.5% of sales in 2010, 4.8% in 2011). Two lines explain almost all of the jump:

| Order | Units | Value | Reversed |
|---|---|---|---|
| 581483 | 80,995 | C$268,751 | 12 minutes later |
| 541431 | 74,215 | C$121,212 | 16 minutes later |

Together they are 34% of all cancellation value. They look like keying mistakes: the order was entered and reversed within minutes. Without them the rate is 2.5% in 2010 and 2.3% in 2011, so cancellations are flat.

The pipeline checks every single sale line over £25,000 (`outlier:sale_line_over_25k`, a warning that does not block the run). A line the same customer reversed for the exact amount within 24 hours counts as a corrected mistake; any other big line is flagged for a person to review. All three big lines in this data were reversed within 16 minutes, so none is open.

An earlier version of this analysis counted refunded fees as cancellations, which made the rate look twice as high. That is written up in [decision 14](decisions.md).

## 7. Guest checkouts hide 13.6% of revenue

C$4.1M of net product revenue has no customer ID, so it cannot be segmented, retained or won back. Even a small sign-up incentive at checkout would make part of it reachable.

## 8. Twelve-month outlook

`gold.mart_revenue_forecast` forecasts each of the next 12 months as the same month last year. That simple method beat SARIMA and a growth-adjusted version in a backtest ([decision 15](decisions.md)) and forecast the Jan to Nov 2011 total within 1.9%.

| | Net product revenue |
|---|---|
| Forecast, Dec 2011 to Nov 2012 | C$14.8M |
| Range (+/- the 10.9% average monthly backtest error) | C$13.2M to C$16.4M |

Single months are less certain than the year: the average monthly error was 10.9%. The two biggest misses cancel out. April 2011 came in 23% below its forecast and May 25% above it, which fits the UK holidays that year (a late Easter plus an extra bank holiday at the end of April) pushing orders into May. Together the two months were within 0.4% of the forecast, so for planning, two-month or quarterly totals are much safer than single months.

## Limits of this data

- Two years from one UK online retailer that sells mostly to wholesalers; the patterns may not hold for a pure consumer shop.
- Customer spend excludes guest checkouts.
- Manual credit notes (`M`) are treated as fee corrections. One of them reverses a C$62K product sale (order 556444), so product revenue is overstated by that amount.
- The retention value in section 2 is an association, not a measured effect.
