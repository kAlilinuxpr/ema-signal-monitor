# EMA Signal Monitor (Web)

אתר עצמאי (Python stdlib בלבד, ללא תלויות חיצוניות) שמנטר Binance בזמן אמת, מציג נרות יפנים, מתריע על צליבות EMA 10/20 וממודד את הצלחת הסיגנלים.

## מה יש
- גרף **נרות יפנים** עם רזולוציית זמן: `1m / 5m / 15m / 30m / 1h / 4h / 1d`
- קווי EMA מהיר/איטי + קו מחיר חי מקווקו, וטולטיפ OHLC בריחוף (crosshair)
- מחיר חי בזמן אמת (Binance ticker, כל ~2 שניות)
- סיגנלים LONG/SHORT על נר סגור בלבד, עם **פילטרי אמינות**:
  - התאמת מגמה לטיימפריים גבוה יותר (HTF alignment)
  - מסנן תנודתיות/שוק ריינג' (ADX מינימלי) וסינון EMAs צמודים (הפרדה מינימלית ב-ATR)
  - אישור כוח: שיפוע EMA, גוף נר מינימלי, סגירה מעבר ל-EMAs במרחק ATR, ואישור ווליום מול ממוצע
  - בקרת רעש: cooldown אחרי סיגנל ודילוג על מצבי שוק חלשים
- **ניהול סיכון**: יציאה ב-SL/TP מבוסס ATR (עם מינימום R:R) או בסיגנל הפוך מאושר; PnL מחושב נטו לאחר עמלות/slippage משוערים
- **מדידת ביצועים אוטומטית**: WIN/LOSS/DRAW, אחוז הצלחה, ממוצע, ועקומת רווח מצטבר
- **התראת צליל** בדפדפן + התראת מערכת (אחרי אישור), עם מתג הפעלה
- השרת רץ ומנטר **גם כשהאתר סגור**, ושומר היסטוריה ותוצאות לקובץ `.signals_history_<symbol>_<interval>.json`
- חיווי טריות נתונים, רענון ידני, ו-retry עם backoff על תקלות רשת
- ללא תלויות חיצוניות: אין Flask/FastAPI, אין CDN, אין npm

> אין שליחת פקודות מסחר. ניטור/התראות/מדידה בלבד.

## הרצה
```bash
python3 app.py
# http://localhost:8000
```

משתני סביבה עיקריים: `SYMBOL` (BTCUSDT), `PORT` (8000), `STATE_DIR`, `HORIZON_CANDLES` (8).

משתני סביבה לפילטרים/סיכון (אופציונלי): `ADX_MIN`, `ATR_PERIOD`, `MIN_EMA_SEP_ATR`, `MIN_BODY_ATR`, `MIN_CLOSE_BEYOND_EMA_ATR`, `VOL_SPIKE_FACTOR`, `VOL_AVG_PERIOD`, `COOLDOWN_CANDLES`, `SL_ATR_MULT`, `TP_ATR_MULT`, `MIN_RR`, `FEE_PCT`, `SLIPPAGE_PCT`.

## פריסה חינמית
- Render: חבר repo, יזהה `render.yaml`, Start: `python app.py`.
- או כל שירות Python שמכבד `PORT`.

הערה: בדיסק לא מתמיד ההיסטוריה עלולה להימחק בין דיפלויים; חבר דיסק מתמיד לשמירה קבועה.

## קבצים
- `app.py` — שרת + ניטור + סיגנלים + מדידת תוצאות + שמירה + API גרף
- `index.html` — ממשק + גרף נרות יפנים/equity + crosshair + צליל
- `render.yaml`, `Procfile`, `requirements.txt`
