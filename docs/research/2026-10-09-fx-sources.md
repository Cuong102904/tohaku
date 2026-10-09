# USD/VND reference rate sources (research, 2026-10-09)

Legend: [V] verified by fetch in this session; [S] from search snippet only; [U] not verified.

## Recommendation
- Primary: Vietcombank (VCB) daily USD rate via the JSON endpoint used by its website:
  `https://www.vietcombank.com.vn/api/exchangerates?date=YYYY-MM-DD` [V: returned JSON with Date, Count=20, Data[] rows
  {currencyCode, cash, transfer, sell}; USD 2026-01-15-ish request -> cash 26061 / transfer 26091 / sell 26391;
  date=2025-12-01 -> Date 2025-12-01T00:00:00, cash 26133 / transfer 26163 / sell 26413. Different dates return different values, so historical by date works].
  Method: loop ~365 dates, polite delay (1 req/s), store `transfer` (or mid of transfer/sell) as rate, source='VCB_transfer'. Keep buy/sell as extra columns if wanted.
  Caveats: undocumented/unofficial endpoint (may change, may block bots); terms of use NOT verified [U] - read vietcombank.com.vn terms; use non-commercial, cache locally, attribute "Source: Vietcombank website". Weekend/holiday behaviour not verified [U] (likely repeats last published or empty; dedupe). Intraday: one snapshot per date only; which time of day unknown [U].
  Retrieval from this environment: WebFetch worked; a plain HTTP client may need browser-like User-Agent [U].
- Official benchmark: SBV central rate (tỷ giá trung tâm), published every business day. Exact sbv.gov.vn URL NOT found/verified [U] (guessed paths returned 404; search returned no sbv.gov.vn page). No bulk download/API verified. Third-party (allratestoday.com) offers SBV history from 2009 but history is paid [S]. SBV weekly "Developments in Money Market and Inter-bank Market" PDFs exist on sbv.gov.vn [S] and cite central rate weekly - could be used for spot checks. Use SBV central rate only if the team can obtain it manually/scrape from sbv.gov.vn (needs a manual look at the site).
- Fallback: Frankfurter v2 `https://api.frankfurter.dev/v2/rates?base=USD&quotes=VND&from=2025-10-09&to=2026-10-09` [V for Sep 2026 slice: daily incl. weekends, e.g. 2026-09-01 26005 ... 2026-09-10 25868; but a query for 2025-10-09..12 returned [] - history depth for VND unverified [U]]. VND is NOT from ECB; the v2 service is a multi-provider blend (29 listed providers can carry VND, e.g. BIS, NBP, BNM, MAS, UST...). The blend/consensus rule and which provider feeds VND is NOT verified [U]. Free, no key; licence at frankfurter.dev/license/ and underlying provider terms [S, not read]. Not an official Vietnam rate -> label as market reference.
- Second fallback: open.er-api.com `https://open.er-api.com/v6/latest/USD` [V]: has VND (25868.38 at fetch), latest only on free tier; attribution "Rates By Exchange Rate API" required, terms https://www.exchangerate-api.com/terms. No history on free tier [S]. Useful only to accrue forward daily snapshots.

## 1. SBV / NHNN central rate
- Published each business day (morning) [S from press]. Banks quote within +/-5% band of the central rate [S, 2023-24 press; current band not verified].
- Exact page URL: not verified. Bulk history/API: not verified. Terms: not verified. Do not cite a URL until someone opens sbv.gov.vn manually.

## 2. Vietcombank
- JSON endpoint above [V]. Columns: cash (buy cash), transfer (buy transfer), sell. Searches also mention older XML `portal.vietcombank.com.vn/UserControls/TVPortal.TyGia/pXML.aspx` and HTML page `.../Personal/TG/Pages/ty-gia.aspx` [S, not fetched, possibly dead]. Third-party wrapper: vapi-vnappmob.readthedocs.io (exchange_rate v2) [S].
- Terms of use: not verified.

## 3. Other free sources
- FRED: search for VND returned 0 series [V]. (FRED has no VND series in its search.)
- ECB (euro foreign exchange reference rates): ~30 currencies, VND not included [S: frankfurter issue lists; frankfurter ECB page says 45 currencies but does not list codes; ECB list is standardly without VND - not directly fetched, [U]].
- IMF / World Bank: not researched in this session [U]; expected monthly/annual only (IMF rates data, WB PA.NUS.FCRF annual) - unverified.
- frankfurter v2: see fallback. v2 providers listing [V] contains no SBV; ECB, IMF, FRED providers do not carry VND per list [V]. VND-capable: BCBO,BCRA,BDI,BI,BIS,BNA,BNM,BOC,BOM,CBC,CBKKW,CBM,CBR,CBSL,CBU,HMRC,INFOREURO,JPC,LB,MAS,NB,NBC,NBK,NBKR,NBP,NBRB,NBU,RBA,UST (BIS/HMRC/INFOREURO/UST monthly-quarterly; JPC weekly).
- open.er-api.com: above. exchangerate.host and Open Exchange Rates free tier: not verified [U] (OXR free tier is typically monthly-limited, USD base; exchangerate.host now needs API key - unverified).

## 4. Card schemes
- Mastercard: "Enhanced Currency Conversion Calculator" API at developer.mastercard.com/enhanced-currency-conversion-calculator/documentation/ - subscription service with daily and historical conversion rates [S]. Public consumer converter on mastercard.com exists; historical/bulk not verified [U].
- Visa: Foreign Exchange Rate API (developer.visa.com/capabilities/foreign_exchange/docs-getting-started) returns base conversion rate + issuer markup + total [S]; business/API product, not public bulk history. Public Visa FX calculator: not verified [U].
- Rates are set per business day (Enfuce doc: Visa ~01:00 GMT, Mastercard ~18:00 GMT, as of 2022; may have changed) [S]. Scheme rates are wholesale rates derived from market/interbank rates; cardholder/issuer or acquirer (DCC/MCP) adds markup. Therefore the scheme settlement rate is NOT the SBV central rate or VCB rate; for the POC, treat VCB/SBV series as an illustrative reference and add a configurable markup (bps) when simulating cross-currency settlement. [general knowledge, not source-verified]

## 5. ISO 4217 [V]
- Maintenance agency: SIX (https://www.six-group.com/en/products-services/financial-information/market-reference-data/data-standards.html).
- List One XML: https://www.six-group.com/dam/download/financial-information/data-center/iso-currrency/lists/list-one.xml (Pblshd 2026-09-17): VND numeric 704, minor units 0; USD numeric 840, minor units 2.
