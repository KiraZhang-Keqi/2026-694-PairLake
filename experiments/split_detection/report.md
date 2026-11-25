# Split detection report (#54)

Generated 2026-11-25 by `classify.py` from `processed/flags/big_moves` (all variants), `raw/corporate_actions` and raw prices of both sources (Tiingo: 190 tickers, 137,789 rows).

A flag is one (ticker, day) with |`ret_1d`| > 40 %. Class definitions: docstring of `classify.py`. Real moves are kept in the clean profile, the other classes stay quarantined.

| Class | Flags |
|---|---:|
| confirmed_split | 83 |
| real_move | 14 |
| missing_split | 0 |
| data_error | 0 |
| unconfirmed | 183 |
| **total** | **280** |

## Flags without a split on the day

| Ticker | Date | Flagged by | `ret_1d` | Other source | Class |
|---|---|---|---:|---:|---|
| AAL | 2020-06-04 | yfinance | +0.4110 |  | unconfirmed |
| ADT | 2020-08-03 | yfinance | +0.5656 |  | unconfirmed |
| AFRM | 2021-08-30 | yfinance | +0.4667 |  | unconfirmed |
| ALNY | 2022-08-03 | yfinance | +0.4933 |  | unconfirmed |
| APA | 2020-03-09 | yfinance | -0.5386 |  | unconfirmed |
| APP | 2024-11-07 | yfinance | +0.4627 | +0.4627 | real_move |
| ARM | 2024-02-08 | yfinance | +0.4789 | +0.4789 | real_move |
| ARMK | 2020-03-19 | yfinance | +0.4119 |  | unconfirmed |
| ARWR | 2020-09-16 | yfinance | +0.4033 |  | unconfirmed |
| ASTS | 2021-06-08 | yfinance | +0.5137 |  | unconfirmed |
| ASTS | 2022-03-09 | yfinance | +0.4489 |  | unconfirmed |
| ASTS | 2024-05-16 | yfinance | +0.6862 |  | unconfirmed |
| ASTS | 2024-05-29 | yfinance | +0.6923 |  | unconfirmed |
| ASTS | 2024-08-15 | yfinance | +0.5070 |  | unconfirmed |
| AUR | 2021-11-19 | yfinance | +0.5142 |  | unconfirmed |
| AXSM | 2021-08-09 | yfinance | -0.4650 |  | unconfirmed |
| AXSM | 2022-06-27 | yfinance | +0.5139 |  | unconfirmed |
| AXSM | 2022-08-19 | yfinance | +0.4035 |  | unconfirmed |
| BBIO | 2021-12-27 | yfinance | -0.7198 |  | unconfirmed |
| BBIO | 2023-03-06 | yfinance | +0.5198 |  | unconfirmed |
| BBIO | 2023-07-17 | yfinance | +0.7585 |  | unconfirmed |
| BE | 2020-03-19 | yfinance | +0.4235 |  | unconfirmed |
| BE | 2020-03-24 | yfinance | +0.4447 |  | unconfirmed |
| BE | 2024-11-15 | yfinance | +0.5919 | +0.5919 | real_move |
| BEKE | 2022-03-16 | yfinance | +0.6435 |  | unconfirmed |
| BIIB | 2020-11-04 | yfinance | +0.4397 |  | unconfirmed |
| BNTX | 2020-03-17 | yfinance | +0.6650 |  | unconfirmed |
| CHRD | 2020-03-09 | yfinance | -0.6163 |  | unconfirmed |
| CHRD | 2020-03-13 | yfinance | +1.7027 |  | unconfirmed |
| CHRD | 2020-03-16 | yfinance | -0.5800 |  | unconfirmed |
| CHRD | 2020-04-23 | yfinance | +1.3103 |  | unconfirmed |
| CHRD | 2020-06-05 | yfinance | +1.2500 |  | unconfirmed |
| CHRD | 2020-06-08 | yfinance | +0.6190 |  | unconfirmed |
| CHRD | 2020-11-11 | yfinance | +0.8889 |  | unconfirmed |
| CHRD | 2020-11-20 | yfinance | +257.3333 |  | unconfirmed |
| COMP | 2022-11-11 | yfinance | +0.4403 |  | unconfirmed |
| CORT | 2020-09-02 | yfinance | +0.5845 |  | unconfirmed |
| CRDO | 2023-02-15 | yfinance | -0.4680 | -0.4680 | real_move |
| CRDO | 2024-12-03 | yfinance | +0.4789 | +0.4789 | real_move |
| CTRE | 2020-03-19 | yfinance | +0.5438 |  | unconfirmed |
| CVE | 2020-03-09 | yfinance | -0.5246 |  | unconfirmed |
| CVNA | 2020-03-24 | yfinance | +0.4304 |  | unconfirmed |
| CVNA | 2022-08-05 | yfinance | +0.4007 |  | unconfirmed |
| CVNA | 2022-12-07 | yfinance | -0.4292 |  | unconfirmed |
| CVNA | 2023-01-12 | yfinance | +0.4600 |  | unconfirmed |
| CVNA | 2023-06-08 | yfinance | +0.5602 |  | unconfirmed |
| CVNA | 2023-07-19 | yfinance | +0.4020 |  | unconfirmed |
| CYTK | 2020-10-08 | yfinance | -0.4215 |  | unconfirmed |
| CYTK | 2021-07-19 | yfinance | +0.4041 |  | unconfirmed |
| CYTK | 2023-12-27 | yfinance | +0.8254 |  | unconfirmed |
| CZR | 2020-03-24 | yfinance | +0.4416 |  | unconfirmed |
| DOCU | 2021-12-03 | yfinance | -0.4222 |  | unconfirmed |
| DRS | 2020-03-19 | yfinance | +0.5545 |  | unconfirmed |
| DXCM | 2024-07-26 | yfinance | -0.4066 |  | unconfirmed |
| EAT | 2020-03-19 | yfinance | +0.4423 |  | unconfirmed |
| EDU | 2021-07-23 | yfinance | -0.5422 |  | unconfirmed |
| ENLT | 2023-02-10 | yfinance | +5.8269 |  | unconfirmed |
| EPAM | 2022-02-28 | yfinance | -0.4568 |  | unconfirmed |
| ESNT | 2020-03-18 | yfinance | -0.4288 |  | unconfirmed |
| FANG | 2020-03-09 | yfinance | -0.4465 |  | unconfirmed |
| FCNCA | 2023-03-27 | yfinance | +0.5374 |  | unconfirmed |
| FER | 2020-03-13 | yfinance | +0.4320 |  | unconfirmed |
| FLR | 2020-03-19 | yfinance | +0.7618 |  | unconfirmed |
| FRCB | 2023-03-13 | yfinance | -0.6183 | -0.6183 | real_move |
| FRCB | 2023-03-20 | yfinance | -0.4711 | -0.4711 | real_move |
| FRCB | 2023-04-25 | yfinance | -0.4937 | -0.4938 | real_move |
| FRCB | 2023-04-28 | yfinance | -0.4330 | -0.4330 | real_move |
| GL | 2024-04-11 | yfinance | -0.5314 |  | unconfirmed |
| GLPI | 2020-03-16 | yfinance | -0.4110 |  | unconfirmed |
| GME | 2020-10-08 | yfinance | +0.4412 |  | unconfirmed |
| GME | 2021-01-13 | yfinance | +0.5739 |  | unconfirmed |
| GME | 2021-01-22 | yfinance | +0.5108 |  | unconfirmed |
| GME | 2021-01-26 | yfinance | +0.9271 |  | unconfirmed |
| GME | 2021-01-27 | yfinance | +1.3484 |  | unconfirmed |
| GME | 2021-01-28 | yfinance | -0.4429 |  | unconfirmed |
| GME | 2021-01-29 | yfinance | +0.6787 |  | unconfirmed |
| GME | 2021-02-02 | yfinance | -0.6000 |  | unconfirmed |
| GME | 2021-02-04 | yfinance | -0.4211 |  | unconfirmed |
| GME | 2021-02-24 | yfinance | +1.0394 |  | unconfirmed |
| GME | 2021-03-08 | yfinance | +0.4121 |  | unconfirmed |
| GME | 2021-03-25 | yfinance | +0.5269 |  | unconfirmed |
| GME | 2024-05-13 | yfinance | +0.7440 |  | unconfirmed |
| GME | 2024-05-14 | yfinance | +0.6010 |  | unconfirmed |
| GME | 2024-06-06 | yfinance | +0.4745 |  | unconfirmed |
| GSAT | 2021-01-12 | yfinance | +0.6182 |  | unconfirmed |
| GSAT | 2021-01-20 | yfinance | +0.4891 |  | unconfirmed |
| GSAT | 2021-02-09 | yfinance | +0.6911 |  | unconfirmed |
| GSAT | 2021-04-26 | yfinance | +0.4783 |  | unconfirmed |
| GSAT | 2021-08-30 | yfinance | +0.6434 |  | unconfirmed |
| HOOD | 2021-08-04 | yfinance | +0.5041 |  | unconfirmed |
| HUT | 2021-01-08 | yfinance | +0.5364 |  | unconfirmed |
| IBRX | 2020-01-13 | yfinance | +0.9101 |  | unconfirmed |
| IBRX | 2020-12-21 | yfinance | +0.5614 |  | unconfirmed |
| IBRX | 2023-05-05 | yfinance | +0.4315 |  | unconfirmed |
| IBRX | 2023-05-11 | yfinance | -0.5514 |  | unconfirmed |
| IBRX | 2023-05-15 | yfinance | +0.4123 |  | unconfirmed |
| IBRX | 2024-04-26 | yfinance | +0.4384 |  | unconfirmed |
| IMVT | 2021-02-02 | yfinance | -0.4208 |  | unconfirmed |
| IMVT | 2023-09-26 | yfinance | +0.9704 |  | unconfirmed |
| INSM | 2020-02-03 | yfinance | +0.4060 |  | unconfirmed |
| INSM | 2024-05-28 | yfinance | +1.1845 |  | unconfirmed |
| KNTK | 2020-11-05 | yfinance | +2.0449 |  | unconfirmed |
| KOD | 2022-02-23 | yfinance | -0.8042 |  | unconfirmed |
| KOD | 2023-07-24 | yfinance | -0.4582 |  | unconfirmed |
| KRYS | 2021-11-29 | yfinance | +1.2165 |  | unconfirmed |
| KRYS | 2024-02-26 | yfinance | +0.4102 |  | unconfirmed |
| MDGL | 2022-12-19 | yfinance | +2.6807 |  | unconfirmed |
| MTDR | 2020-03-09 | yfinance | -0.6412 |  | unconfirmed |
| NBIS | 2022-02-24 | tiingo | -0.4031 |  | unconfirmed |
| NCLH | 2020-03-24 | yfinance | +0.4219 |  | unconfirmed |
| OHI | 2020-03-19 | yfinance | +0.4976 |  | unconfirmed |
| ORKA | 2020-05-28 | yfinance | +3.8633 |  | unconfirmed |
| ORKA | 2024-04-03 | yfinance | +0.9006 |  | unconfirmed |
| OSCR | 2023-03-28 | yfinance | +0.5627 |  | unconfirmed |
| OVV | 2020-03-09 | yfinance | -0.7204 |  | unconfirmed |
| OXY | 2020-03-09 | yfinance | -0.5343 |  | unconfirmed |
| PBF | 2020-03-13 | yfinance | +0.4829 |  | unconfirmed |
| PCVX | 2022-10-24 | yfinance | +0.6035 |  | unconfirmed |
| PDD | 2022-03-16 | yfinance | +0.5606 |  | unconfirmed |
| PECO | 2021-07-06 | yfinance | +2.0000 |  | unconfirmed |
| PECO | 2021-07-12 | yfinance | -0.6639 |  | unconfirmed |
| PECO | 2021-07-15 | yfinance | +2.8176 |  | unconfirmed |
| PFGC | 2020-03-16 | yfinance | -0.4257 |  | unconfirmed |
| PFGC | 2020-03-19 | yfinance | +0.5911 |  | unconfirmed |
| PR | 2020-03-09 | yfinance | -0.6316 |  | unconfirmed |
| PR | 2020-03-19 | yfinance | +0.4801 |  | unconfirmed |
| PR | 2020-06-08 | yfinance | +0.4430 |  | unconfirmed |
| PRAX | 2022-06-06 | yfinance | -0.7811 |  | unconfirmed |
| PRAX | 2023-03-03 | yfinance | -0.6586 |  | unconfirmed |
| PTGX | 2020-05-08 | yfinance | +0.8370 |  | unconfirmed |
| PTGX | 2021-09-17 | yfinance | -0.6200 |  | unconfirmed |
| PTGX | 2021-10-11 | yfinance | +0.9386 |  | unconfirmed |
| PTGX | 2022-04-26 | yfinance | -0.4995 |  | unconfirmed |
| PTGX | 2023-03-07 | yfinance | +0.5191 |  | unconfirmed |
| QXO | 2020-08-04 | yfinance | +0.9853 |  | unconfirmed |
| QXO | 2023-12-04 | yfinance | +2.4033 |  | unconfirmed |
| QXO | 2024-07-24 | yfinance | +0.5632 |  | unconfirmed |
| QXO | 2024-07-30 | yfinance | -0.8008 |  | unconfirmed |
| RBLX | 2021-11-09 | yfinance | +0.4223 |  | unconfirmed |
| RDDT | 2024-10-30 | yfinance | +0.4197 | +0.4197 | real_move |
| RIOT | 2020-11-17 | yfinance | +0.4841 |  | unconfirmed |
| RIOT | 2021-02-08 | yfinance | +0.4025 |  | unconfirmed |
| RKT | 2021-03-02 | yfinance | +0.7119 |  | unconfirmed |
| RYTM | 2022-07-12 | yfinance | +0.4222 |  | unconfirmed |
| SIRI | 2023-07-20 | yfinance | +0.4226 |  | unconfirmed |
| SIVB | 2023-03-09 | tiingo | -0.6041 |  | real_move |
| SKM | 2021-12-27 | yfinance | -0.4023 |  | unconfirmed |
| SM | 2020-03-09 | yfinance | -0.6126 |  | unconfirmed |
| SM | 2020-04-29 | yfinance | +0.7460 |  | unconfirmed |
| SMMT | 2021-12-20 | yfinance | -0.4799 |  | unconfirmed |
| SMMT | 2022-08-22 | yfinance | +0.4818 |  | unconfirmed |
| SMMT | 2022-12-06 | yfinance | +1.9427 |  | unconfirmed |
| SMMT | 2024-05-30 | yfinance | +2.7206 |  | unconfirmed |
| SMMT | 2024-09-09 | yfinance | +0.5599 |  | unconfirmed |
| SNAP | 2022-02-04 | yfinance | +0.5882 |  | unconfirmed |
| SNAP | 2022-05-24 | yfinance | -0.4308 |  | unconfirmed |
| SOFI | 2021-01-07 | yfinance | +0.5792 |  | unconfirmed |
| SRRK | 2020-10-27 | yfinance | +1.1880 |  | unconfirmed |
| SRRK | 2020-10-28 | yfinance | +0.4467 |  | unconfirmed |
| SRRK | 2024-10-07 | yfinance | +3.6199 |  | unconfirmed |
| SSL | 2020-03-09 | yfinance | -0.4604 |  | unconfirmed |
| SSL | 2020-04-07 | yfinance | +0.5906 |  | unconfirmed |
| SUPN | 2020-07-24 | yfinance | +0.4423 |  | unconfirmed |
| SUPN | 2022-11-23 | yfinance | -0.8406 |  | unconfirmed |
| SUPN | 2022-11-28 | yfinance | +5.7188 |  | unconfirmed |
| SYM | 2022-06-08 | yfinance | +1.2055 |  | unconfirmed |
| SYM | 2022-06-09 | yfinance | -0.4210 |  | unconfirmed |
| SYM | 2022-06-14 | yfinance | +0.4056 |  | unconfirmed |
| SYM | 2023-07-31 | yfinance | +0.5064 |  | unconfirmed |
| SYM | 2023-11-21 | yfinance | +0.4015 |  | unconfirmed |
| SYRE | 2022-06-02 | yfinance | -0.5133 |  | unconfirmed |
| SYRE | 2022-08-19 | yfinance | +0.8020 |  | unconfirmed |
| SYRE | 2022-10-28 | yfinance | +0.6140 |  | unconfirmed |
| SYRE | 2022-11-30 | yfinance | -0.6598 |  | unconfirmed |
| SYRE | 2023-06-22 | yfinance | +3.3019 |  | unconfirmed |
| TGTX | 2020-12-10 | yfinance | +0.4085 |  | unconfirmed |
| TGTX | 2022-01-27 | yfinance | -0.4050 |  | unconfirmed |
| TGTX | 2022-11-10 | yfinance | +0.6337 |  | unconfirmed |
| TGTX | 2023-08-01 | yfinance | -0.4930 |  | unconfirmed |
| TRGP | 2020-03-09 | yfinance | -0.5291 |  | unconfirmed |
| TSEM | 2022-02-15 | yfinance | +0.4208 | +0.4208 | real_move |
| VFS | 2023-08-10 | yfinance | +0.7306 |  | unconfirmed |
| VFS | 2023-08-15 | yfinance | +2.5464 |  | unconfirmed |
| VFS | 2023-08-22 | yfinance | +1.0887 |  | unconfirmed |
| VFS | 2023-08-25 | yfinance | +0.4035 |  | unconfirmed |
| VFS | 2023-08-29 | yfinance | -0.4384 |  | unconfirmed |
| VFS | 2024-05-13 | yfinance | +0.5150 |  | unconfirmed |
| VICR | 2023-07-26 | yfinance | +0.5772 |  | unconfirmed |
| VNOM | 2020-03-09 | yfinance | -0.4492 |  | unconfirmed |
| W | 2020-03-24 | yfinance | +0.4284 |  | unconfirmed |
| W | 2020-04-06 | yfinance | +0.4122 |  | unconfirmed |
| WAL | 2023-03-13 | yfinance | -0.4706 | -0.4706 | real_move |
| WAL | 2023-05-05 | yfinance | +0.4923 | +0.4923 | real_move |
| WES | 2020-03-09 | yfinance | -0.5479 |  | unconfirmed |
| XMTR | 2024-08-08 | yfinance | +0.4047 |  | unconfirmed |
| XPEV | 2022-11-30 | yfinance | +0.4728 |  | unconfirmed |
| ZM | 2020-09-01 | yfinance | +0.4078 |  | unconfirmed |

## Confirmed splits

| Ticker | Date | Flagged by | `ret_1d` | Other source | Class |
|---|---|---|---:|---:|---|
| AAPL | 2020-08-31 | yfinance | -0.7415 |  | confirmed_split |
| AMZN | 2022-06-06 | yfinance | -0.9490 |  | confirmed_split |
| ANET | 2021-11-18 | yfinance | -0.7491 |  | confirmed_split |
| ANET | 2024-12-04 | yfinance | -0.7456 | +0.0175 | confirmed_split |
| APH | 2021-03-05 | yfinance | -0.4873 |  | confirmed_split |
| APH | 2024-06-12 | yfinance | -0.4890 | +0.0219 | confirmed_split |
| AVGO | 2024-07-15 | yfinance | -0.8992 | +0.0080 | confirmed_split |
| CELH | 2023-11-15 | yfinance | -0.6709 |  | confirmed_split |
| CHDN | 2023-05-22 | yfinance | -0.5071 |  | confirmed_split |
| CM | 2022-05-16 | yfinance | -0.4917 |  | confirmed_split |
| CMG | 2024-06-26 | yfinance | -0.9799 |  | confirmed_split |
| CNQ | 2024-06-11 | yfinance | -0.4987 |  | confirmed_split |
| COO | 2024-02-20 | yfinance | -0.7427 |  | confirmed_split |
| CP | 2021-05-14 | yfinance | -0.8007 |  | confirmed_split |
| CPRT | 2022-11-04 | yfinance | -0.4940 |  | confirmed_split |
| CPRT | 2023-08-22 | yfinance | -0.4966 |  | confirmed_split |
| CSGP | 2021-06-28 | yfinance | -0.9038 |  | confirmed_split |
| CSX | 2021-06-29 | yfinance | -0.6689 |  | confirmed_split |
| CTAS | 2024-09-12 | yfinance | -0.7487 |  | confirmed_split |
| DECK | 2024-09-17 | yfinance | -0.8346 |  | confirmed_split |
| DELL | 2021-11-02 | yfinance | -0.5103 |  | confirmed_split |
| DXCM | 2022-06-13 | yfinance | -0.7684 |  | confirmed_split |
| EDU | 2021-03-12 | yfinance | -0.8954 |  | confirmed_split |
| EDU | 2022-04-07 | yfinance | +8.4444 |  | confirmed_split |
| EDU | 2022-04-08 | yfinance | +9.1092 |  | confirmed_split |
| ETR | 2024-12-13 | yfinance | -0.4993 |  | confirmed_split |
| EW | 2020-06-01 | yfinance | -0.6695 |  | confirmed_split |
| EXLS | 2023-08-02 | yfinance | -0.8030 |  | confirmed_split |
| FTNT | 2022-06-23 | yfinance | -0.7960 | +0.0200 | confirmed_split |
| GE | 2021-08-02 | yfinance | +6.7683 |  | confirmed_split |
| GME | 2022-07-22 | yfinance | -0.7669 |  | confirmed_split |
| GOOGL | 2022-07-18 | yfinance | -0.9512 | -0.0246 | confirmed_split |
| HUT | 2023-12-04 | yfinance | +3.6300 |  | confirmed_split |
| ISRG | 2021-10-05 | yfinance | -0.6599 |  | confirmed_split |
| KNTK | 2020-07-01 | yfinance | +16.5238 |  | confirmed_split |
| KNTK | 2022-06-09 | yfinance | -0.5243 |  | confirmed_split |
| LRCX | 2024-10-03 | yfinance | -0.9004 |  | confirmed_split |
| MCHP | 2021-10-13 | yfinance | -0.5017 |  | confirmed_split |
| MKC | 2020-12-01 | yfinance | -0.4992 |  | confirmed_split |
| MLI | 2023-10-23 | yfinance | -0.5022 |  | confirmed_split |
| MNST | 2023-03-28 | yfinance | -0.5070 |  | confirmed_split |
| MSTR | 2024-08-08 | yfinance | -0.8909 |  | confirmed_split |
| MTCH | 2020-07-01 | yfinance | -0.7181 |  | confirmed_split |
| NDAQ | 2022-08-29 | yfinance | -0.6721 |  | confirmed_split |
| NEE | 2020-10-27 | yfinance | -0.7496 |  | confirmed_split |
| NLY | 2022-09-26 | yfinance | +2.6460 |  | confirmed_split |
| NTES | 2020-10-02 | yfinance | -0.8078 |  | confirmed_split |
| NVDA | 2021-07-20 | yfinance | -0.7522 |  | confirmed_split |
| NVDA | 2024-06-10 | yfinance | -0.8993 | +0.0075 | confirmed_split |
| NVO | 2023-09-20 | yfinance | -0.4936 |  | confirmed_split |
| ODFL | 2024-03-28 | yfinance | -0.4875 |  | confirmed_split |
| ORKA | 2024-09-03 | yfinance | +9.6250 |  | confirmed_split |
| OVV | 2020-01-27 | yfinance | +3.5752 |  | confirmed_split |
| PANW | 2022-09-14 | yfinance | -0.6683 |  | confirmed_split |
| PANW | 2024-12-16 | yfinance | -0.4849 |  | confirmed_split |
| PRAX | 2023-11-29 | yfinance | +14.8455 |  | confirmed_split |
| QXO | 2024-06-06 | yfinance | +12.4887 |  | confirmed_split |
| RDY | 2024-11-05 | yfinance | -0.8025 |  | confirmed_split |
| RTX | 2020-04-03 | yfinance | -0.4195 |  | confirmed_split |
| RYAAY | 2024-09-30 | yfinance | -0.5990 |  | confirmed_split |
| SGI | 2020-11-24 | yfinance | -0.7551 |  | confirmed_split |
| SHOP | 2022-06-29 | yfinance | -0.9056 | -0.0564 | confirmed_split |
| SHW | 2021-04-01 | yfinance | -0.6616 |  | confirmed_split |
| SIRI | 2024-09-10 | yfinance | +9.2547 |  | confirmed_split |
| SKM | 2021-11-30 | yfinance | +0.5421 |  | confirmed_split |
| SMCI | 2024-10-01 | yfinance | -0.9026 | -0.0262 | confirmed_split |
| SNX | 2020-12-01 | yfinance | -0.5258 |  | confirmed_split |
| SONY | 2024-10-09 | yfinance | -0.7998 | +0.0012 | confirmed_split |
| SRE | 2023-08-22 | yfinance | -0.4987 | +0.0027 | confirmed_split |
| SYRE | 2023-09-08 | yfinance | +22.2945 |  | confirmed_split |
| TECH | 2022-11-30 | yfinance | -0.7401 |  | confirmed_split |
| TPL | 2024-03-27 | yfinance | -0.6568 |  | confirmed_split |
| TSCO | 2024-12-20 | yfinance | -0.7958 |  | confirmed_split |
| TSLA | 2020-08-31 | yfinance | -0.7749 |  | confirmed_split |
| TSLA | 2022-08-25 | yfinance | -0.6678 | -0.0035 | confirmed_split |
| TTD | 2021-06-17 | yfinance | -0.8947 |  | confirmed_split |
| TTEK | 2024-09-09 | yfinance | -0.7976 |  | confirmed_split |
| TU | 2020-03-18 | yfinance | -0.5277 |  | confirmed_split |
| UHAL | 2022-11-10 | yfinance | -0.8987 |  | confirmed_split |
| VRNS | 2021-03-15 | yfinance | -0.6666 |  | confirmed_split |
| WIT | 2024-12-11 | yfinance | -0.5000 | +0.0000 | confirmed_split |
| WMT | 2024-02-26 | yfinance | -0.6605 |  | confirmed_split |
| WSM | 2024-07-09 | yfinance | -0.5013 |  | confirmed_split |

Unconfirmed means the second source has no return that day, not that the move is wrong. Two agreeing sources are strong evidence, not proof.
