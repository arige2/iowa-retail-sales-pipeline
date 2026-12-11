"""GraphQL API over the gold (marts) tables, for the web dashboard and any other app.

Ingestion uses REST APIs; serving uses GraphQL, so each chart asks for exactly the fields it needs
in one request. It connects as the read-only ai_reader user, so the API can never change data.

Run:   uvicorn api:app --app-dir src --port 8000
Try:   http://localhost:8000/graphql  (GraphiQL playground in the browser)
"""
import os
from datetime import date
from decimal import Decimal
from functools import lru_cache
from typing import Optional

import psycopg
import strawberry
from dotenv import find_dotenv, load_dotenv
from fastapi import FastAPI
from psycopg.rows import dict_row
from strawberry.fastapi import GraphQLRouter

load_dotenv(find_dotenv(usecwd=True))


@lru_cache(maxsize=128)
def fetch(sql: str, params: tuple = ()) -> tuple:
    """Run a read-only query and return the rows as dicts. Results are cached: the data changes once a month."""
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5434"),
        user="ai_reader",
        password=os.environ["AI_READER_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
        row_factory=dict_row,
    ) as conn:
        conn.read_only = True
        return tuple(conn.execute(sql, params).fetchall())


def num(value: Optional[Decimal]) -> Optional[float]:
    return None if value is None else float(value)


@strawberry.type
class Kpis:
    total_sales: float
    total_bottles: int
    stores: int
    counties: int
    first_date: date
    last_date: date


@strawberry.type
class MonthSales:
    year_month: str
    sales_dollars: float
    bottles: int
    mom_change_pct: Optional[float]


@strawberry.type
class CountyMonth:
    year_month: str
    sales_dollars: float
    snow_days: Optional[int]


@strawberry.type
class County:
    county_fips: str
    county_name: str
    population: Optional[int]
    sales_dollars: float
    dollars_per_person: Optional[float]

    @strawberry.field(description="This county's sales month by month (only fetched when asked for).")
    def monthly(self) -> list[CountyMonth]:
        rows = fetch(
            """select year_month, sales_dollars, snow_days from marts.agg_county_month
               where county_fips = %s order by year_month""",
            (self.county_fips,),
        )
        return [CountyMonth(year_month=r["year_month"], sales_dollars=num(r["sales_dollars"]),
                            snow_days=r["snow_days"]) for r in rows]


@strawberry.type
class Category:
    category_name: str
    sales_dollars: float
    share_pct: float


@strawberry.type
class InventoryRisk:
    store_name: str
    store_city: Optional[str]
    item_name: str
    usual_gap_days: float
    days_since_last_order: int
    times_usual_gap: float


COUNTY_SQL = """
    select county_fips, county_name, max(population) as population,
           sum(sales_dollars) as sales_dollars,
           round(sum(sales_dollars) / nullif(max(population), 0), 2) as dollars_per_person
    from marts.agg_county_month
    where county_fips <> '00000' and (%s::int is null or left(year_month, 4)::int = %s::int)
    group by county_fips, county_name
"""


def to_county(r: dict) -> County:
    return County(county_fips=r["county_fips"], county_name=r["county_name"], population=r["population"],
                  sales_dollars=num(r["sales_dollars"]), dollars_per_person=num(r["dollars_per_person"]))


@strawberry.type
class Query:
    @strawberry.field(description="Headline numbers for the whole dataset.")
    def kpis(self) -> Kpis:
        r = fetch("""select sum(sales_dollars) as total_sales, sum(sales_bottles) as total_bottles,
                            count(distinct store_no) as stores, count(distinct county_fips) as counties,
                            min(sale_date) as first_date, max(sale_date) as last_date
                     from marts.fct_sales""")[0]
        return Kpis(total_sales=num(r["total_sales"]), total_bottles=r["total_bottles"], stores=r["stores"],
                    counties=r["counties"], first_date=r["first_date"], last_date=r["last_date"])

    @strawberry.field(description="Sales per month with the change from the month before.")
    def monthly_sales(self) -> list[MonthSales]:
        rows = fetch("""select year_month, sales_dollars, bottles,
                               round(100.0 * (sales_dollars - lag(sales_dollars) over w)
                                     / lag(sales_dollars) over w, 1) as mom_change_pct
                        from (select to_char(sale_date, 'YYYY-MM') as year_month,
                                     sum(sales_dollars) as sales_dollars, sum(sales_bottles) as bottles
                              from marts.fct_sales group by 1) m
                        window w as (order by year_month)
                        order by year_month""")
        return [MonthSales(year_month=r["year_month"], sales_dollars=num(r["sales_dollars"]),
                           bottles=r["bottles"], mom_change_pct=num(r["mom_change_pct"])) for r in rows]

    @strawberry.field(description="Counties ranked by total sales or by sales per person. year: e.g. 2025, or leave empty for all.")
    def counties(self, year: Optional[int] = None, per_person: bool = False, limit: int = 10) -> list[County]:
        order = "dollars_per_person" if per_person else "sales_dollars"
        rows = fetch(COUNTY_SQL + f" order by {order} desc nulls last limit %s", (year, year, min(limit, 100)))
        return [to_county(r) for r in rows]

    @strawberry.field(description="One county by its FIPS code, e.g. 19153 for Polk.")
    def county(self, county_fips: str) -> Optional[County]:
        rows = fetch(f"select * from ({COUNTY_SQL}) c where county_fips = %s", (None, None, county_fips))
        return to_county(rows[0]) if rows else None

    @strawberry.field(description="Top liquor categories by sales, optionally inside one county (name in capitals).")
    def top_categories(self, county_name: Optional[str] = None, limit: int = 10) -> list[Category]:
        rows = fetch(
            """select p.category_name, sum(f.sales_dollars) as sales_dollars,
                      round(100.0 * sum(f.sales_dollars) / sum(sum(f.sales_dollars)) over (), 1) as share_pct
               from marts.fct_sales f
               join marts.dim_product p using (item_no)
               join marts.dim_county c using (county_fips)
               where %s::text is null or c.county_name = upper(%s::text)
               group by 1 order by 2 desc limit %s""",
            (county_name, county_name, min(limit, 50)),
        )
        return [Category(category_name=r["category_name"], sales_dollars=num(r["sales_dollars"]),
                         share_pct=num(r["share_pct"])) for r in rows]

    @strawberry.field(description="Store + item pairs that usually reorder often but have gone quiet (possible stockout).")
    def inventory_risk(self, limit: int = 15) -> list[InventoryRisk]:
        rows = fetch(
            """with as_of as (select max(sale_date) as d from marts.fct_sales),
               orders as (select distinct store_no, item_no, sale_date from marts.fct_sales where not is_return),
               gaps as (select store_no, item_no, sale_date,
                               sale_date - lag(sale_date) over (partition by store_no, item_no order by sale_date) as gap
                        from orders),
               pattern as (select store_no, item_no, count(*) as orders, avg(gap) as avg_gap, max(sale_date) as last_order
                           from gaps group by 1, 2 having count(*) >= 6)
               select s.store_name, s.store_city, p.item_name, round(pt.avg_gap, 1) as usual_gap_days,
                      a.d - pt.last_order as days_since_last_order,
                      round((a.d - pt.last_order) / pt.avg_gap, 1) as times_usual_gap
               from pattern pt cross join as_of a
               join marts.dim_store s using (store_no)
               join marts.dim_product p using (item_no)
               where a.d - pt.last_order > 3 * pt.avg_gap and a.d - pt.last_order <= 90 and pt.avg_gap <= 14
               order by pt.orders desc, times_usual_gap desc
               limit %s""",
            (min(limit, 100),),
        )
        return [InventoryRisk(store_name=r["store_name"], store_city=r["store_city"], item_name=r["item_name"],
                              usual_gap_days=num(r["usual_gap_days"]),
                              days_since_last_order=r["days_since_last_order"],
                              times_usual_gap=num(r["times_usual_gap"])) for r in rows]


schema = strawberry.Schema(query=Query)

app = FastAPI(title="Iowa retail sales API")
app.include_router(GraphQLRouter(schema), prefix="/graphql")


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}
