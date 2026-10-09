# Fee structure research: interchange, merchant pricing, connector cost

Date of research: 2026-10-09. Legend: [V] = read directly from the cited page/document in this session; [S] = from a search-engine summary or secondary source only; [U] = not verified / not public.

## 1. Visa / Mastercard published interchange

### Visa USA (verified, downloaded and parsed)
- URL: https://usa.visa.com/content/dam/VCOM/download/merchants/visa-usa-interchange-reimbursement-fees.pdf  [V] — version "18 April 2026", "Visa Public". Covers only transactions inside the 50 US states + DC. Interchange is paid between banks; merchants pay "merchant discount" (stated in the doc intro).
- Document sections: A Consumer Check Card (debit) exempt/regulated; B Consumer Prepaid; C Consumer Credit; D Credit performance threshold criteria; E Corporate & Purchasing; F Business/Corporate/Purchasing Prepaid; G Business (excl. prepaid); H Other; I International transactions (cards issued outside US used at US merchant).
- DIMENSIONS that determine a rate [V]: (1) card funding/type: debit (check) / credit / prepaid / commercial (business, corporate, purchasing); (2) regulated vs exempt issuer (Reg II; regulated debit = 0.05% + $0.21); (3) product tier (credit: Visa Infinite Spend Qualified / Not Qualified, Signature, Signature Preferred, Traditional Rewards, All Other); (4) presentment: Card Present vs Card Not Present (separate tables); (5) "fee program" = merchant segment / industry (Supermarket, Retail, Restaurant, Travel, Insurance, Education, Healthcare, Real Estate, Government, Charity, Utility, Fuel, Small Ticket, Recurring, e-Commerce Basic/Preferred, Bill Payment); (6) ticket size thresholds (e.g. Services >= $100, Education/Healthcare/Real Estate >= $500); (7) merchant performance tier (Tier 0-III, Performance Threshold); (8) incentives/qualifiers: CNP incentives -0.05/-0.10/-0.15% for EMV token / DCAP authentication; (9) domestic vs international/inter-regional (section I); (10) downgrade (non-qualified) rate. Note: Visa fee programs are keyed on fee program names and MCC-based merchant segments, not directly on a raw MCC in the PDF text.
- Rate SHAPE [V]: percentage + fixed per-transaction (e.g. "1.65% + $0.15"), sometimes with cap ("0.65% + $0.15 ($2.00 Cap)") or minimum ("2.70% (min. $0.08)") or flat only ("$0.75"). Incentives are negative bps adjustments.
- Example magnitudes (US, April 2026) [V]:
  - Exempt debit, CPS/Card Not Present Debit and e-Commerce Basic: 1.65% + $0.15; CPS/Retail 2 CNP debit: 0.65% + $0.15 ($2.00 cap); Regulated debit (all CNP): 0.05% + $0.21.
  - Consumer credit CNP: Product 1 row: Signature Preferred 2.50% + $0.10; Traditional Rewards 2.04% + $0.10; All Other 1.89% + $0.10; Infinite Spend Qualified 2.60% + $0.10 (Infinite Not Qualified 2.20% + $0.10). Recurring Tier 1: Traditional/All Other 1.33% + $0.05. Travel 1: 1.75%-2.55% + $0.10. Restaurant 1: 2.20-2.70% (min $0.08). Non-Qualified Consumer Credit: 3.15% + $0.10.
  - Commercial CNP: "Commercial Card Not Present 2.70% + $0.10" (section E, Corporate/Purchasing); Business Debit CNP exempt 2.45% + $0.10.
  - International (cards issued outside US, at US merchant), section I: Product Base 1.10% (Classic) / 1.85% (Signature) / 1.98% (Infinite) / 2.00% (commercial); Alternative (CNP) 1.60% Classic; Downgrade +0.05%.
- Visa Asia Pacific intra-regional (foreign card at Australian merchants; Vietnam-issued cards are listed among the eligible markets) [V]: https://www.visa.com.au/about-visa/ap-intra-regional-interchange.html . Dimensions: product (Classic, Gold, Premium, Super Premium, High Net Worth, Commercial, Premium Commercial) x fee program (Product Base = card present; Alternative = CNP cleared within 3 days (7 for airline); Acquirer Downgrade). Pure percentage, no fixed fee. Classic 1.22% CP / 1.35% CNP / 1.40% downgrade; Gold 1.42/1.55/1.60; Premium 1.88/1.88/1.93; Super Premium 2.02/2.02/2.07; High Net Worth 2.35/2.35/2.40; Commercial 2.00/2.00/2.05. No effective date shown on page. Useful as an order-of-magnitude for cross-border Visa CNP in APAC.
- Visa USA AU-style regional pages exist for other markets (e.g. Visa Russia doc separates domestic e-commerce CNP): https://usa.visa.com:443/content/dam/VCOM/global/support-legal/documents/visa-russian-federation-interchange-reimbursement-fees.pdf [S, not opened].
- Visa Vietnam: no public Vietnam domestic interchange schedule found. [U] (a guessed URL visa.com.vn/... returned 404).

### Mastercard
- Mastercard publishes region/country schedules; found (via search, not parsed) [S]:
  - Asia/Pacific interregional and intraregional rates, Malaysia intracountry: https://www.mastercard.com/content/dam/mccom/ap/malaysia/documents/MC_MY_Interchange%20Rates.pdf
  - Australia domestic: https://www.mastercard.com/content/dam/mccom/aus/document/Australia%20Domestic%20Interchange%20Rates%20Debit.pdf (also ...Prepaid.pdf, Australia%20International%20Interchange%20Rates.pdf)
- Dimensions per search summary [S]: Interchange Rate Descriptor (IRD) / "Interchange Category Name" x Mastercard product (Core, Premium, Super Premium, Business...) x card present / CNP / digital commerce / tokenised x intra-country / intraregional / interregional. Shape: % + fixed. Example magnitudes [S, unverified against PDF]: APAC interregional Consumer Rate I (Digital Commerce) 1.60% Core; intraregional digital commerce 1.25% Core; Malaysia domestic credit CNP 0.48% + 0.00 for most categories; Large Ticket Cross Border IRD B9 0.325% (CNP > USD 10,000, B2B only).
- Mastercard US / EU full interchange PDFs: not retrieved. [U]

## 2. EU Interchange Fee Regulation (Regulation (EU) 2015/751)
- Official summary: https://eur-lex.europa.eu/EN/legal-content/summary/fees-for-card-based-payments.html [S: page fetch was empty; content confirmed via search summary]. Parliament OEIL summary [V]: https://oeil.europarl.europa.eu/oeil/en/document-summary?id=1389999 — debit cap 0.2%, credit cap 0.3% of transaction value; applies where both payer's and payee's PSP are in the EU (intra-EU); regulation dated 29 April 2015, applies from 8 June 2015, caps from 9 Dec 2015. Member States may set lower caps (debit: or flat <= EUR 0.05; credit: lower domestic cap). Business/commercial cards used only for business expenses are exempt from the caps [S]. Note: the OEIL summary text said the caps are not limited to consumer cards; the 0.2/0.3% label "consumer cards" comes from the EUR-Lex summary / law-firm commentary [S]. Treat "consumer cards" as the commonly cited scope and commercial cards as outside the cap. Primary legal text (CELEX:32015R0751) could not be fetched.
- Cross-border / inter-regional CNP: European Commission made Visa/Mastercard commitments binding in April 2019: for consumer cards issued outside the EEA used at EEA merchants, interregional CNP caps are 1.15% (debit) and 1.5% (credit); card-present caps 0.2% / 0.3%. Extended voluntarily to November 2029 [S: Commission press release coverage; fintechfutures.com/paytech/visa-and-mastercard-to-extend-inter-regional-interchange-fee-caps-in-the-eea-until-2029 ; Commission 2019 press release mirrored at https://www.eurobank.gr/-/media/eurobank/pdf/press-release-european-commission-29-04-19]. Scheme fees are excluded from these commitments (CMSPI, [S]).

## 3. Scheme fees (network fees)
- Not published as one consolidated public table; fee schedules exist per scheme/market but are mostly distributed to members. Structure [S]: (a) assessment / volume fee (percentage of volume; Mastercard Canada schedule: 8 bps), (b) cross-border fee (Mastercard Canada: 60 bps for CAD, 100 bps with DCC; TD Canada schedule lists a Visa cross-border assessment 1.13% for non-CAD single-currency), (c) per-transaction processing/authorisation/clearing fees, (d) newer fees: tokenization, "Digital Commerce Service Fee" on CNP authorizations (Visa, 2025) [S]. Generic explainer ranges: assessment 0.09-0.15%, cross-border 0.40-1.00%+ [S, ixopay explainer; low reliability, conflicts with the 8 bps Mastercard figure].
- Sources: https://www.mastercard.ca/content/dam/mccom/en-ca/Documents/Network%20Assessment%20Fee%20as%20of%20November%201%202018_ENG.pdf (403 on fetch; figure from search excerpt only); https://cmspi.com/200-million-in-estimated-cost-for-international-scheme-fee-updates/ (CMSPI: Mastercard Australia cross-border fee 0.75% to 1.15% expected, April 2026 [S]); https://www.ixopay.com/blog/understanding-scheme-fees .
- Vietnam-specific scheme fees: [U], not public.
- Conclusion: scheme fees should be modelled as mock but in this order of magnitude: ~0.08-0.15% assessment + 0 to ~1% cross-border + ~0.01-0.05 per-txn (the per-txn figure is NOT verified; mark as assumption).

## 4. Merchant pricing models
- Stripe (US page, "United States (English)") [V]: https://stripe.com/pricing — domestic cards 2.9% + 30 cents; +1.5% international cards; +1% if currency conversion; +0.5% manually entered cards; dispute fee $15; "IC+ pricing" is custom for large volume (no rates published); payout schedule daily/weekly/monthly; instant payout 1.5% (min 50 cents). Region dependent (other countries have other % + fixed). Stripe Vietnam is not a supported merchant country (not checked here) [U].
- Adyen [V]: https://www.adyen.com/pricing (Global English page, "$" shown without currency code): fixed processing fee $0.13 + payment-method fee; Visa / Mastercard / Maestro: "Interchange++ + 0.60%" (markup 0.60%); American Express NA 3.3% + $0.10, Global 3.95%; Diners/Discover 3.95%; JCB (Global) 3.75% (IC++ in specific situations); UnionPay 3%. Euro page shows EUR 0.11 fixed [S]. Region pages: https://www.adyen.com/en_GB/pricing , /en_SG/pricing , /en_IN/pricing. Real contracts are negotiated and volume tiered; the published figures are list prices. Model for mock: blended = single % + fixed; IC++ = interchange + scheme fee + markup (+ fixed per txn).
- Blended vs IC++ definition in Adyen's FAQ: "tracks Interchange rates and scheme fees" per transaction [V, same page].

## 5. MCC
- ISO 18245 "Retail financial services - Merchant category codes"; current edition ISO 18245:2023 (Feb 2023), replaced 2003 edition; maintained by ISO/TC 68 [S: Wikipedia https://en.wikipedia.org/wiki/ISO_18245 , classification.codes]. Card networks implement their own lists on top.
- Official list: Visa Merchant Data Standards Manual, MCC listing in Section 2: https://usa.visa.com/dam/VCOM/download/merchants/visa-merchant-data-standards-manual.pdf (copy dated April 2025 per search; AU mirror https://www.visa.com.au/dam/VCOM/download/merchants/visa-merchant-data-standards-manual.pdf dated April 2024) [S, not opened]. Licence: Visa copyright; free to download but not open-licensed; do not redistribute.
- Open dataset: https://github.com/greggles/mcc-codes (mcc_codes.csv/json/jsonl; columns mcc, edited_description, combined_description, usda_description, irs_description, irs_reportable; descriptions from USDA and IRS; licence The Unlicense) [V]. Suitable for the mock MCC dimension; credit the source anyway. Code count not stated on the page.
- Typical examples: 5411 grocery, 5812 restaurants, 4511 airlines, 7011 hotels [S].

## 6. Vietnam
- Thông tư 35/2012/TT-NHNN (28/12/2012, in force from 1/3/2013) [V via english.luatvietnam.vn]: https://english.luatvietnam.vn/circular-no-35-2012-tt-nhnn-dated-december-28-2012-of-the-state-bank-of-vietnam-stipulating-on-charges-of-the-inland-debit-card-service-75879-doc1.html . It is the fee framework for domestic debit card services charged to CARDHOLDERS (issuance 0-100,000 VND; annual 0-60,000; ATM withdrawal internal up to 3,000 from 2015, external 0-3,000; transfer 0-15,000; etc.). It bans merchants from charging cardholders a POS fee. It does NOT address interchange or merchant discount rate. Current status: not confirmed (site shows "Updating"; not found repealed). [U for status].
- Thông tư 18/2024/TT-NHNN on bank card activities (issued 28/6/2024, effective 1/7/2024), amended by Thông tư 45/2025/TT-NHNN (19/11/2025, effective 5/1/2026) [S via consolidated text link https://vbpl.moj.gov.vn/TW/Lists/vbpq/Attachments/186079/30.2025.VBHN.NHNN.docx and lawnet.vn]. I did not find whether it repeals 35/2012. The earlier claim "Thông tư 17/2025 amends 35/2012" is not supported by anything found.
- Domestic interchange caps: no public SBV-set cap or published domestic interchange schedule found. [U]. Domestic card-present transactions must route through a licensed switch (Baker McKenzie summary of Circular 28/2019: https://www.bakermckenzie.com//-/media/files/insight/publications/2020/02/changes-in-regulations-on-bank-card-operations-february-2020.pdf [S]); CNP not clearly addressed [S].
- NAPAS: switching fee schedule not found publicly; NHNN-directed fee reduction/exemption policy: transfers under 1 million VND free through NAPAS (2024 report) and ATM/POS switching fee reductions in 2021 [S: div.gov.vn articles, thitruongtaichinhtiente.vn]. Exact NAPAS per-txn fee: [U].
- Acquirer merchant fee example: VietinBank card acceptance fee schedule page https://vietinbank.vn/en/ca-nhan/cong-cu-tien-ich/bieu-phi-va-bieu-mau/dich-vu-chap-nhan-thanh-toan-the-40-html — figures are in an attachment not readable here; search summary claims 0.5% for domestic-issued Visa/MC e-commerce and 1.09% via payment intermediaries [S, unverified, unclear scope].

## 7. Settlement delay
- Stripe [V] https://docs.stripe.com/payouts : US initial 2 business days; Australia 2; New Zealand 4; UAE 5; Thailand 7; Japan 7 calendar initial then 4 business day default; Germany/UK 7 calendar days initial then 3 business days default; India 2 business days domestic, 5 international. First payout generally 7-14 days. Daily payouts follow the account settlement timing.
- Adyen [S: docs.adyen.com/essentials/getting-paid , https://docs.adyen.com/account/sales-day-payout]: default payout delay about 2 days from "sales day" (capture day); weekends/bank holidays skipped; Amex-heavy merchants 7 business days; contract-dependent.
- Vietnam acquirers: not verified. [U]
- So T+1 to T+3 business days is the standard range; T+7 for new/high-risk merchants. For mock use T+1, T+2, T+3 (plus T+7 for new merchants).

## 8. Proposed minimal schema (mock; SCD2 on all three)
All tables: surrogate `*_id`, `effective_from` (date, inclusive), `effective_to` (date, exclusive, NULL or 9999-12-31 = current), `is_current` bool, `data_origin` ('reference_pattern'|'simulated'). Amounts here are rates, not money. Natural key + effective_from is unique; windows must not overlap per natural key.

### interchange_rate
Natural key: (scheme, region_type, card_funding, card_product_tier, card_segment, channel, mcc_group, ticket_band). Columns:
- interchange_rate_id PK
- scheme: VISA | MASTERCARD | JCB | NAPAS
- region_type: DOMESTIC | INTRA_REGIONAL | INTER_REGIONAL (source: Visa section I, Mastercard intra/inter regional, EU IFR)
- card_funding: DEBIT | CREDIT | PREPAID
- card_segment: CONSUMER | COMMERCIAL
- card_product_tier: CLASSIC | GOLD | PREMIUM | SUPER_PREMIUM | NA (Visa AP page, Visa US credit tiers)
- channel: CNP_ECOM | CNP_RECURRING | CNP_MOTO (CP excluded since the POC is online only)
- mcc_group (FK to mcc_group; e.g. RETAIL, TRAVEL, INSURANCE, EDUCATION, GOVERNMENT, UTILITY, GENERAL) — Visa fee programs are by merchant segment
- ticket_band_min_minor / ticket_band_max_minor nullable (Visa thresholds)
- rate_pct numeric(6,4), fixed_fee_minor bigint, fixed_fee_currency, min_fee_minor null, cap_fee_minor null
- is_downgrade bool (non-qualified surcharge)
Value ranges (mock; source): consumer debit domestic CNP 0.2-0.65% (EU IFR cap 0.2%, Visa US exempt 0.65%+$0.15, regulated 0.05%+$0.21); consumer credit domestic CNP 0.3-1.9% (EU cap 0.3% to Visa US 1.33-2.04%+$0.05-0.10); intra-regional APAC CNP Classic 1.35% Gold 1.55% Premium 1.88% Super Premium 2.02% (Visa AP page); inter-regional into EEA CNP 1.15% debit / 1.5% credit (EC commitments [S]); commercial 2.00-2.70% (Visa AP/US); downgrade +0.05% (Visa) ; fixed fee 0 to 0.15 USD-equivalent (Visa US). Vietnam NAPAS domestic debit: no public source; assume 0.2-0.5% flagged as simulated. JCB: no public source found; copy Visa shape, simulated.

### merchant_pricing
Natural key: (merchant_id, pricing_model, card_scheme, region_type, card_funding, currency). Columns:
- merchant_pricing_id PK; merchant_id FK
- pricing_model: BLENDED | INTERCHANGE_PLUS_PLUS
- card_scheme (nullable = all), region_type (DOMESTIC|INTERNATIONAL), card_funding (nullable)
- blended: blended_pct numeric(6,4), blended_fixed_fee_minor
- ic++: markup_pct numeric(6,4), markup_fixed_fee_minor; interchange and scheme fee passed through at cost (join to interchange_rate and connector_cost at txn time)
- intl_surcharge_pct, fx_surcharge_pct, refund_fee_minor, chargeback_fee_minor, currency
- CHECK: BLENDED requires blended_pct not null; IC++ requires markup_pct not null.
Value ranges: blended 2.9% + 30 cents (Stripe US [V]), +1.5% international card, +1% currency conversion, dispute fee 15 USD; IC++ markup 0.60% + 0.13 USD (Adyen [V]); JCB/Amex style flat scheme-rates 3.75-3.95% (Adyen [V]); Adyen EUR fixed 0.11 [S]. VND equivalents must be converted by you; the cited numbers are USD/EUR and are list prices of non-Vietnamese PSPs, so Vietnamese blended rates (assumed ~2.2-3.0% domestic, ~3-3.5% international) are NOT verified. The 0.5% VietinBank figure is unverified.

### connector_cost
Natural key: (connector_id, scheme, region_type, card_funding, currency). Columns:
- connector_cost_id PK; connector_id FK (fictional acquirer names per project rules)
- scheme, region_type, card_funding (nullable = all)
- acquirer_markup_pct numeric(6,4), acquirer_fixed_fee_minor
- scheme_assessment_pct, scheme_cross_border_pct, scheme_fixed_fee_minor (grouped as scheme fees)
- fx_fee_pct; refund_fee_minor; chargeback_fee_minor
- settlement_delay_days int (business days, T+n), payout_frequency (DAILY|WEEKLY)
- currency
Value ranges: acquirer markup 0.10-0.60% (Adyen 0.60% list [V]; lower for volume [S, merchantcostconsulting 0.25%+0.10 over 8M/month]); scheme assessment 0.08% (Mastercard Canada [S]); cross-border 0.60-1.15% (Mastercard Canada 0.60/1.00, Mastercard AU 0.75->1.15 [S], TD/Visa 1.13 [S]); settlement T+1 to T+3, T+7 new merchants (Stripe [V], Adyen [S]); chargeback fee ~10-15 USD (Stripe 15 [V], Adyen 10 [S]).

### Supporting
- mcc(mcc PK, description, mcc_group) loaded from greggles/mcc-codes (Unlicense) [V]. Note the CLAUDE.md rule: label origin of each dataset as real / reference-pattern / simulated; all values above are reference-pattern at best.

## 9. Not verified (summary)
Mastercard US/EU interchange PDFs; Vietnam domestic interchange, NAPAS fee schedule, whether TT 35/2012 is still in force, and whether Vietnamese acquirers publish T+n; JCB interchange; scheme fee per-transaction amounts; EUR-Lex primary text (only OEIL and secondary); EC 2024 extension primary notice.
