Our main principle is: **"Trust nothing, validate everything, and *never* delete."**

If a record is so broken it's useless, we don't just drop it. We move the original, untouched message to an `_invalid` collection (our "dead-letter queue"). This way, we can always go back and see exactly what broke.

Here’s how we decide what's good and what's not.

---

## The Golden Rules (Our Dealbreakers)

We have three hard-and-fast rules. If a record breaks any of these, it's an automatic discard (it goes to the `_invalid` collection).

1.  **No ID, No Entry:** A record *must* have a `truck_id`. If we don't know which truck sent the data, it's useless to us.
2.  **No Time, No Entry:** A record *must* have a `timestamp` we can understand. If we don't know *when* it happened, we can't use it.
3.  **No Clones Allowed:** We automatically reject any `event_id` that we've already seen. This keeps our data clean from producer errors or network hiccups that send duplicates.

---

## How We Fix the Mess

For everything else, we try to fix it before letting it through.

### 1. Handling Messy Text (Strings)
This is where most of the simple mistakes happen.
* **Fixing "Shouting" and Typos:** We force everything to **lowercase**. So, `'EN_RUTA'`, `'enruta'`, and `'En_Ruta'` all become `'en_ruta'`.
* **Trimming the Fat:** We **strip all extra spaces** from the beginning or end of text. So, `" t-1001 "` becomes `"t-1001"`.

### 2. Handling Broken Numbers
* **Text-to-Number:** We're smart about text in number fields. If we see `"ochenta"` (eighty) or `"90 C"`, our script knows to pull out the number `80.0` or `90.0`.
* **Sanity Checks:** We check if numbers are physically possible. A `latitude` of `200` is impossible, so we'd treat it as `null`. A `speed_kmh` of `999` is also impossible, so we'd nullify it.
* **Unit Conversion:** We standardize units. If `cargo_unit` is `'lbs'` or `'Libras'`, we convert the `cargo_weight` to `kg` so we can compare everything fairly.

### 3. Handling Missing Data (Nulls)
* **The Dealbreakers:** As mentioned, if a `truck_id` or `timestamp` is missing, the record is discarded.
* **Educated Guesses (Imputation):** Where it makes sense, we fill in the blanks.
    * If a `driver_id` is missing, we fill it in with `"desconocido"`.
    * If a GPS ping is valid but the `speed_kmh` is missing, we safely assume the speed is `0` (it's better than `null`).
    * If a `cargo_weight` is missing or the units are weird (like `"gallons"`), we set it to `null`. Guessing the weight is too risky.