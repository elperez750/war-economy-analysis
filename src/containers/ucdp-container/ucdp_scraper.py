import requests, time
from src.containers.utils.azure_utils import *

START_YEAR = int(os.getenv("START_YEAR", '1989'))
END_YEAR = int(os.getenv("END_YEAR", '1991'))



# This function will basically get our country codes and call scrape country for all these countries
# We will then create a dataframe, aggregate numbers and push this to azure as a blob
def main():
    print(f"DEBUG: START_YEAR = {START_YEAR}")
    print(f"DEBUG: END_YEAR = {END_YEAR}")
    print(f"DEBUG: Date range will be {START_YEAR}-01-01 to {END_YEAR}-12-31")

    gw_codes = get_country_codes()

    all_events = []
    print(gw_codes[:5])
    for country in gw_codes:
        print(f"\n=== Starting retrieval for country code: {country} ===")
        scrape_country(country, all_events)


    # Building the dataframe
    df = pd.DataFrame(all_events)
    agg = cast_and_aggregate(df)
    blob_name = generate_blob_filename("ucdp", START_YEAR, END_YEAR)
    upload_to_blob(agg ,blob_name, "ucdp-data")


# This is the actual logic of what fields will be scraped for each country
def scrape_country(country, all_events):
    base_url = "https://ucdpapi.pcr.uu.se/api/gedevents/25.1"

    # Start year and end year dynamically set
    params = {
        "Country": country,
        "StartDate": f"{START_YEAR}-01-01",
        "EndDate": f"{END_YEAR}-12-31",
        "pagesize": 1000
    }

    url = base_url

    while True:
        try:
            r = requests.get(url, params=params, timeout=30)
            r.raise_for_status()
            payload = r.json()

            events = payload.get("Result", [])
            all_events.extend(events)

            next_url = payload.get("NextPageUrl")
            if not next_url:
                break
            url, params = next_url, None  # NextPageUrl already includes query params
            time.sleep(1)  # gentle pacing
        except requests.exceptions.HTTPError as e:
            print(f"HTTP Error {e.response.status_code}: {e}")
            if e.response.status_code == 400:
                print("Bad request - possibly rate limited or invalid date range")
                time.sleep(5)  # Wait 5 seconds before retrying
                continue
            else:
                raise

    print("\n--- Retrieval Complete ---")
    print(f"Total events retrieved: {len(all_events)}")


# We will aggregate multiple fields for each country based on year
def cast_and_aggregate(df):

    # Parse dates & cast numerics safely
    df["date_start"] = pd.to_datetime(df.get("date_start"), errors="coerce")
    for col in ["best", "low", "high", "deaths_civilians"]:
        df[col] = pd.to_numeric(df.get(col), errors="coerce").fillna(0).astype(int)

    # Aggregate to Country–Year
    agg = (
        df.groupby(["country_id", "country", "year"], dropna=False)
          .agg(
              ged_events          = ("id", "count"),
              ged_events_fatal    = ("best", lambda x: (x > 0).sum()),
              ged_deaths_best     = ("best", "sum"),
              ged_deaths_low      = ("low", "sum"),
              ged_deaths_high     = ("high", "sum"),
              ged_deaths_civilians= ("deaths_civilians", "sum"),
              ged_dyads           = ("dyad_new_id", "nunique"),
              ged_state_events    = ("type_of_violence", lambda x: (x == 1).sum()),
              ged_nonstate_events = ("type_of_violence", lambda x: (x == 2).sum()),
              ged_onesided_events = ("type_of_violence", lambda x: (x == 3).sum()),
          )
          .reset_index()
          .sort_values(["country_id", "year"])
    )

    return agg



if __name__ == "__main__":
    main()
