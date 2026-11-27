# Résultats de l'extension météo Silver

Exécution validée : `20261127T171117539051Z`. Bronze → Silver → Gold : passed.

| Indicateur | Résultat |
|---|---:|
| Accidents conservés (Grande-Bretagne, 2021–2025) | 513,801 |
| Dans la boîte londonienne, années 2021–2025 | 124,378 |
| Météo reconstruite et appariée | 124,357 |
| Couverture du périmètre choisi | 99.983 % |
| Couverture de l'ensemble national | 24.203 % |
| Comparables avec un code policier 1–7 | 110,448 |
| Accords avec le code policier | 91,651 |
| Taux d'accord parmi les comparables | 82.981 % |
| Distance maximale observée au point météo | 16.338 km |
| Écart temporel maximal | 30.0 min |

## Statuts de rapprochement

- `ambiguous_local_time` : 20
- `matched` : 124,357
- `nonexistent_local_time` : 1
- `outside_scope` : 389,423

## Lecture des résultats

L'accord mesure la concordance entre deux descriptions différentes : un relevé policier local et une réanalyse horaire sur grille. Un désaccord ne désigne pas une erreur certaine de l'une des sources. Le seuil de vent de 40 km/h est une convention du projet. La couverture est limitée au périmètre londonien sur 2021–2025 et ne doit pas être présentée comme un enrichissement météo national complet.

Le travail Silver ajouté comprend acquisition traçable, normalisation JSON, contrôle des unités et clés, gestion des changements d'heure, rapprochement spatial et temporel, reconstruction indépendante, statuts d'exclusion et analyse de désaccord. Les totaux des deux nouvelles tables Gold se réconcilient avec tous les accidents, y compris ceux hors périmètre.

[Méthodologie](weather_methodology.md) · [Métriques et matrice de confusion](weather_quality.json) · [Comparaison Gold](weather_comparison.csv) · [Notebook](../notebooks/weather_extension.ipynb) · [Complément PDF](pdf/weather_extension.pdf)
