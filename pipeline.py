import pandas as pd
import sqlite3

DB = "airline.db"

def extract():
    airlines_cols = ["airline_id", "name", "alias", "iata", "icao", "callsign", "country", "active"]
    airports_cols = ["airport_id", "name", "city", "country", "iata", "icao", "lat", "lon",
                     "altitude", "timezone", "dst", "tz_name", "type", "source"]
    routes_cols = ["airline_code", "airline_id", "src_airport", "src_airport_id",
                   "dst_airport", "dst_airport_id", "codeshare", "stops", "equipment"]
    airlines = pd.read_csv("data/airlines.dat", names=airlines_cols, na_values="\\N")
    airports = pd.read_csv("data/airports.dat", names=airports_cols, na_values="\\N")
    routes = pd.read_csv("data/routes.dat", names=routes_cols, na_values="\\N")
    print(f"EXTRACT: airlines={len(airlines)}, airports={len(airports)}, routes={len(routes)}")
    return airlines, airports, routes

def transform(airlines, airports, routes):
    routes = routes.dropna(subset=["airline_id", "src_airport_id", "dst_airport_id"]).copy()
    for col in ["airline_id", "src_airport_id", "dst_airport_id"]:
        routes[col] = routes[col].astype(int)
    routes = routes.drop_duplicates()
    airlines = airlines[airlines["airline_id"] > 0].drop_duplicates(subset=["airline_id"])
    airports = airports.drop_duplicates(subset=["airport_id"])
    print(f"TRANSFORM: routes {len(routes)} rows after cleaning")
    return airlines, airports, routes

def quality_checks(airlines, airports, routes):
    assert len(routes) > 0, "routes காலியா இருக்கு!"
    assert routes[["airline_id", "src_airport_id", "dst_airport_id"]].notna().all().all(), "Join key-ல null இருக்கு!"
    assert not routes.duplicated().any(), "routes-ல duplicate இருக்கு!"
    assert airlines["airline_id"].is_unique, "airline_id unique இல்ல!"
    assert airports["airport_id"].is_unique, "airport_id unique இல்ல!"
    orphan = (~routes["src_airport_id"].isin(airports["airport_id"])).sum()
    print(f"QUALITY: எல்லா checks-உம் pass ✅ (orphan source airports: {orphan} routes)")

def load(airlines, airports, routes):
    conn = sqlite3.connect(DB)
    airlines.to_sql("airlines", conn, if_exists="replace", index=False)
    airports.to_sql("airports", conn, if_exists="replace", index=False)
    routes.to_sql("routes", conn, if_exists="replace", index=False)
    conn.close()
    print("LOAD: 3 tables database-ல சேமிக்கப்பட்டது ✅")

def run_pipeline():
    a, p, r = extract()
    a, p, r = transform(a, p, r)
    quality_checks(a, p, r)
    load(a, p, r)

if __name__ == "__main__":
    run_pipeline()
