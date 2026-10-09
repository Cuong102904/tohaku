# Settlement file formats: Adyen SDR, Stripe payout reconciliation, PayPal STL

Researched 2026-10-09 from official docs only. Items not on the official page are marked UNVERIFIED.

## 1. Adyen Settlement details report (SDR)

URLs
- https://docs.adyen.com/reporting/settlement-reconciliation/transaction-level/settlement-details-report (the older /settlement-reconciliation/settlement-details-report path returns 404)
- Related: https://docs.adyen.com/reporting/settlement-reconciliation/transaction-level/external-settlement-detail-report ; franchisee "aggregate settlement report" page (https://docs.adyen.com/franchisees/aggregate-settlement-report) has a "Batch Number" column. Aggregate settlement details / payment accounting report: NOT researched in depth (only the search snippet).

File
- CSV by default (also XLS_GEN, TSV, XML, XMLE). Comma delimiter in CSV sample. Dates YYYY-MM-DD. Encoding NOT stated in what I read.
- Names: `settlement_detail_report_batch_<BATCH_NUMBER>` (batch close), `settlement_detail_report_<REPORT_END_DATE>` (single day), `settlement_detail_report_<START>_<END>` (multi-day, scheduled only). Multi-account reports add an 8-char alphanumeric id.
- Cadence: manual, or automatic daily / weekly / monthly / at batch close. Default is one report per merchant account per batch; payable batches close per the account's payout frequency.

Grain
- One row per entry (journal line): a transaction (settled / refund / chargeback), a fee, a deposit correction, an invoice deduction, or a merchant payout. Batch = Batch Number (integer sequence of the settlement; column 17). The MerchantPayout row carries account code, batch number and payout reference (TX...XT) in Modification Reference.

Default 24 columns, in order
Company Account, Merchant Account, Psp Reference (join key to our payment; Adyen's own 16-char reference), Merchant Reference (merchant's own reference), Payment Method, Creation Date, Type, Modification Reference (the modification PSP ref for Settled/Refunded/Chargeback; for MerchantPayout holds account/batch/payout ref), Gross Currency, Gross Debit/Credit (transaction currency), Exchange Rate (gross to net; 1 if same currency; for externally settled payments it is Adyen's reference rate), Net Currency, Net Debit/Credit (settlement currency), Commission, Markup, Scheme Fees, Interchange, Payment Method Variant, Modification Merchant Reference, Batch Number, Reserved4 to Reserved10.
Optional columns (Settings > Report columns): Authorised Date, Payment Fees (NC), Acquirer, Shopper Country, Issuer Country, Clearing Network, Merchant Order Reference, Metadata, ARN, Card Number, Booking Date, Creation Date (AMS), TimeZone (XLS/XLSX only), Balance Currency amounts (Adyen for Platforms only). Adyen warns that adding or reordering columns can break parsers and that real files may have more columns than the sample.

Type (journal type) values
Settled (credit), Refunded (debit), RefundedReversed (credit), Chargeback (debit), SecondChargeback (debit), ChargebackReversed (credit), Fee (debit, monthly), MiscCosts, MerchantPayout (debit), DepositCorrection, ReserveAdjustment, InvoiceDeduction, PaymentCost, Balancetransfer, BankInstructionReturned (credit). Also MatchedStatement, ManualCorrected, EpaPaid exist but their descriptions were not read (last ~15k characters of the page not read).

Fees and signs
- Separate Debit and Credit columns (not signed single column). Deductions go in the debit column.
- Fee breakdown: yes. Commission (NC) = gross minus net, total acquirer withholding. If interchange-level data is provided, Commission is EMPTY and split into Markup (acquirer), Scheme Fees (card scheme), Interchange (issuer); otherwise Commission is filled and the three are empty. Externally settled refunds can show negative commission.
- Monthly "Fee" rows are separate lines in the batch. Payouts are a MerchantPayout row that zeroes out the batch.
- Dates: Creation Date (event time in account time zone), Booking Date (optional), Authorised Date (optional). No available_on concept.
- No footer/total/checksum record mentioned.

Reconciliation hazards
- Commission vs split columns mutually exclusive per row.
- Gross in transaction currency, net in settlement currency, with an exchange rate; externally settled rate is only a reference rate.
- Chargeback modification reference can equal the capture reference (stated as expected).
- Column set is configurable per account.
- Resent-file/late-row behavior: not stated.

## 2. Stripe Payout reconciliation report (itemized)

URLs
- https://docs.stripe.com/reports/payout-reconciliation (columns)
- https://docs.stripe.com/reports/reporting-categories (reporting_category; only the intro was read, the per-category reference list was not fetched)
- Alternative: https://docs.stripe.com/reports/balance (Balance report; not read)

File
- CSV (PDF export for Dashboard, max 5,000 rows). Generated on demand in the Dashboard or via Reporting API (report type payout_reconciliation.itemized.7); schedulable. Webhooks fire twice a day when 00:00 UTC and 12:00 UTC data is ready. File naming and delimiter/encoding: NOT stated in the page read. Only for accounts with automatic payouts. Amounts are in MAJOR units (not minor units).
- Report data availability lags the payout; a payout can arrive before its reconciliation data is ready. Payouts are grouped by estimated arrival date, not bank posting date.

Grain
- One row per balance transaction (charge, refund, dispute, fee, etc.) included in an automatic payout. Payout identified by automatic_payout_id; payout date automatic_payout_effective_at. Instant payouts are NOT itemized.

Itemized columns (payout_reconciliation.itemized.7). D = default on.
- Payout/batch: automatic_payout_id (D), automatic_payout_effective_at (D), automatic_payout_effective_at_utc, payout_reference_token, payout_statement_descriptor, trace_id, trace_id_status, regulatory_tag (Brazil only).
- Transaction ids: balance_transaction_id (D), charge_id (original charge, for charges/refunds/disputes), payment_intent_id, source_id, order_id, invoice_id, invoice_number, subscription_id, customer_id, destination_payment_id, payment_metadata[key], refund_metadata[key], transfer_metadata[key].
- Type/category: reporting_category (D), description (D), dispute_reason, payment_method_type, is_link, is_managed_payments.
- Amounts: gross (D), fee (D), net (D), currency (D), customer_facing_amount, customer_facing_currency, withheld_tax (already inside fee), fee_net_of_withheld_tax.
- Dates: created (D), created_utc, available_on (D), available_on_utc, charge_created, charge_created_utc (auth time if separate auth/capture).
- Card: card_brand, card_country, card_funding, card_network, card_address_*.
- Customer/shipping/connect: customer_name, customer_email, customer_description, customer_address_*, customer_shipping_address_*, shipping_address_*, connected_account_id/name/country/direct_charge_id, statement_descriptor.
- Dashboard-only extras: Product IDs, Product Names, Country.
Related report types on the same page: payout_reconciliation.summary.2 (reporting_category, count, gross, fee, net, currency), failed_payouts.itemized.2 (adds retried_payout_id), ending_balance_reconciliation.itemized.4 (unsettled transactions, adds balance_type), balance.summary.2.

Fees, signs, categories
- Fee breakdown: NO. Only a single `fee` per balance transaction (net = gross - fee). Stripe fees as standalone rows use reporting_category=fee. No interchange/scheme split in this report. (Interchange-plus detail exists elsewhere in Stripe, not verified here.)
- Reporting categories confirmed from the page: charge (type charge/payment), refund (refund/payment_refund), partial_capture_reversal, payout_reversal, transfer, transfer_reversal, platform_earning, platform_earning_refund, fee, connect_reserved_funds, risk_reserved_funds; adjustment is split into dispute, dispute_reversal, failed refund etc. Exact names of dispute categories not verified.
- Sign convention: not stated explicitly on the page. UNVERIFIED (balance transaction API convention is that refunds/disputes have negative gross, but that was not confirmed from these pages).
- Payout row itself: summary section has a payouts category; whether the itemized file has a payout row: UNVERIFIED.
- No footer/checksum described.

Reconciliation hazards
- Report availability lags payout; instant payouts not itemized; multi-currency uses separate payouts per currency (not verified, implied by currency column); dates depend on requested timezone (the *_utc columns exist for this reason); failed payouts and retried payouts appear in a separate report.

## 3. PayPal Settlement Report (STL)

URL
- https://developer.paypal.com/docs/reports/sftp-reports/settlement-report/ (T-code list lives under /reports/reference/tcodes/, not fetched; so T-code values are UNVERIFIED here)

File
- Daily, via SFTP at /ppreports/outgoing, ready before noon in the leading time zone of the window; kept 1 year. CSV or TAB, UTF-8. All Varchar fields double-quoted, embedded quotes doubled.
- Name single account: `STL-yyyymmdd.sequenceNumber.version.format`; multi-account (MAM): `STL-yyyymmdd.reportingWindow.sequenceNumber.totalFiles.version.format`. yyyymmdd = end date of data; sequence 2 digits from 01; version 3 digits; format CSV|TAB. Reporting windows A, H, R, X (time-zone bands). Max 1 million records per file; larger reports split across files (RH only in file 1; RF and RC only in the last file). FH, SC, RF, RC not available in version 001.
- Record order in a file: RH, FH, SH, CH, SB (repeated), SF, SC, RF, RC, FF.

Record types
- RH report header: column_type, report_generation_date (YYYY/MM/DD HH:MM:SS +-hhmm), reporting_window, account_id, report_version.
- FH file header: column_type, file_count.
- SH section header: column_type, reporting_period_start_date, reporting_period_end_date, account_id, partner_account_id (optional).
- CH column header: names of SB fields.
- SB section body (22 fields): column_type, transaction_id (join key, max 24), invoice_id (merchant-side invoice, max 127), paypal_reference_id (max 24), paypal_reference_id_type (ODR, TXN, SUB, PAP), transaction_event_code (T-code, 5 chars; event type), transaction_initiation_date, transaction_completion_date, transaction_debit_or_credit (CR/DR), gross_transaction_amount, gross_transaction_currency, fee_debit_or_credit, fee_amount (transactional fees only), fee_currency, custom_field (256), consumer_id (encrypted hash), payment_tracking_id, store_id, bank_reference_id (debits only), credit_transactional_fee, credit_promotional_fee, credit_term (months).
- SF section footer (19 fields): column_type, currency_of_balance, total_gross_amount_credits, total_gross_amount_debits, total_transaction_fee_credits, total_transaction_fee_debits, beginning/ending available balance (CR/DR + amount), beginning/ending total balance, beginning/ending payable balance, section_record_count.
- SC section record count (column_type, row_count); RF report footer (same 19 fields scoped to whole report, with report_record_count); RC report record count; FF file footer (row count in file).

Signs and amounts
- Amounts are unsigned integers in minor units with no decimal separator (100.00 USD = 10000; 100 JPY = 10000, so JPY is shown x100 per the doc example; note this quirk). Direction from CR/DR column. Shipping/tax/insurance follow the gross direction.
- Fee: single fee_amount per row with its own CR/DR; no interchange/scheme breakdown. Non-transactional fees (handling etc.) appear as their own rows with gross amounts and no fee entry. Fees never amortized across transactions.
- Refunds, chargebacks, reversals, adjustments, reimbursements are separate SB rows with their own T-code and paypal_reference_id pointing to the originating transaction (refund -> originating settlement; chargeback -> disputed sale; etc.).
- Payout (withdrawal): shown by a T-code row (T-code values unverified); the report "reconciles to the Settlement Withdrawal" for time zones PST to 9 hours ahead. No batch/payout id column; the file/day window is the batch.
- Checksums: only record counts and balance totals (SC, RC, FF, SF, RF); no hash checksum.

Reconciliation hazards
- A transaction can settle later than expected (missed cutoff); the row keeps the original transaction date and appears in the report for the day it settled.
- Multi-file split, MAM sections per account, version differences (001 lacks FH/SC/RF/RC), reporting windows by time zone.

## Not verified
- Adyen: encoding, exact descriptions of MatchedStatement/ManualCorrected/EpaPaid, per-column semantics beyond what is listed, late-row/resend behavior; aggregate settlement details and payment accounting report not read.
- Stripe: file naming, delimiter, sign convention, the dispute reporting_category names, whether a payout row appears in itemized CSV; Balance report columns (balance_change_from_activity) not read.
- PayPal: T-code list, how a withdrawal row looks.
