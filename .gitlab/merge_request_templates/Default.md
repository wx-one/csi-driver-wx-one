## Änderung

<!-- Kurz: was ändert sich und warum -->

## Risikoklasse

<!-- genau eine auswählen; Kriterien siehe CHANGE_RISK_CLASSIFICATION.md -->
- [ ] **Standard** — vorab genehmigte, wiederholbare Änderung mit geringem Risiko
- [ ] **Normal** — Feature, Abhängigkeit, Konfiguration oder Infrastruktur
- [ ] **Major** — Mandantengrenze, IAM, Kryptographie, Datenlebenszyklus, Regionsarchitektur oder breite Kundenwirkung
- [ ] **Emergency** — dringende Wiederherstellung von Sicherheit oder Verfügbarkeit; Nachbetrachtung am nächsten Werktag

## Pflichtangaben (bei Standard entbehrlich)

- **Betroffene Dienste / Komponenten / Kunden:**
- **Wirkung auf Vertraulichkeit, Integrität, Verfügbarkeit, Authentizität:**
- **Berührt Mandantentrennung, Datenlokation oder Sicherheitsgrenzen?** ja / nein — wenn ja, wie:
- **Tests und Scans:**
- **Rückweg (Rollback oder Wiederherstellung):** <!-- wie wird die Änderung zurückgenommen bzw. der vorherige Zustand wiederhergestellt -->
- **Restrisiko oder Ausnahme:**

## Kunden

- **Kundenkommunikation nötig?** nein / Information / Ankündigung mit Vorlauf
- **Kundeneinbindung:** keine / Information / Widerspruchsmöglichkeit / ausdrückliche Zustimmung
- **Durchgeführte Kundenkommunikation** (Datum, Kanal, Empfänger):
- **Ergebnis der Kundeneinbindung:** informiert / Frist abgelaufen / zugestimmt / widersprochen — bei Widerspruch: Ergebnis der Abstimmung

## Dokumentation

- [ ] betroffene Dokumentation aktualisiert (System-, Betriebs-, Kundendokumentation)
- [ ] keine Dokumentation betroffen
- **bei Major:** Systembeschreibung, Kontrollmatrix, Register und Kontinuitätspläne geprüft — Ergebnis:

## Freigabe

<!-- Review und Freigabe erfolgen nicht durch den Autor der Änderung. -->
<!-- Normal: Review im Merge Request. Major: zusätzlich Service Owner und Security/Management. -->
- [ ] Review erfolgt (nicht durch den Autor)
- [ ] bei Major: Freigabe Service Owner und Security/Management

/label ~"change"
