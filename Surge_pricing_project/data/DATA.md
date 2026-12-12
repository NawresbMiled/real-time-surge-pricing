# Dataset

**Source:** NYC Taxi and Limousine Commission (TLC), *TLC Trip Record Data*, High Volume For-Hire Vehicle (HVFHV) Trip Records, September 2026.
**Page:** https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
I chose to work with September 2026 so click on”September 2026”  and then click “High Volume For-Hire Vehicle Trip Records”

**Licence/use:** public data published by the NYC TLC.

| Property | Value |
| Rows | 20,987,681 trips, 25 columns |
| Company codes | HV0003 = Uber (15,412,555), HV0005 = Lyft (5,575,126) |
| Subset used | Uber, request time 14-20 Sept 2026: 3,732,414 trips (3,687,528 after cleaning) |
| Columns kept | hvfhs_license_num, request_datetime, pickup_datetime, dropoff_datetime, PULocationID, DOLocationID, trip_miles, trip_time, base_passenger_fare |