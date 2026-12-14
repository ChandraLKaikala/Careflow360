# Optional public-data integration — unimplemented extension

The working CareFlow360 pipeline uses generated events from `01_generate_sample_data.py`. No third-party dataset is required, downloaded, bundled or redistributed. The former `02_kaggle_normalize.py` adapter was removed; **there is no current normalizer that accepts Kaggle CSV variants**.

## Historical references

Earlier project notes referenced [Triagegeist](https://www.kaggle.com/competitions/triagegeist/data) and [Patient_data-Healthcare_Monitoring_System](https://www.kaggle.com/dsv/12719441). Their current availability, license, contents, row counts and suitability were not verified by the December 14, 2026 source audit. These are historical links, not approved input contracts or tested integrations.

## Requirements before using any public source

Obtain explicit source approval and verify the current license/access terms. Inspect the actual schema and identity semantics, confirm that the data is synthetic or otherwise approved for this workspace, and build a reviewed adapter into the four CareFlow event contracts. Test patient/encounter identity, event timestamps, ADT lifecycle, nulls, duplicates, units, class labels and retry behavior in an isolated namespace.

Keep downloaded files out of Git and preserve source/version evidence. Do not mix an unreviewed public cohort with the scheduled generator's committed manifests. Existing generator/validation contracts are not proof that an arbitrary CSV is safe or compatible.

Marketplace content similarly needs applicable permission and a separately reviewed integration. No provider dataset access or processing is part of this quickstart or audit.
