# SOSI assessment

## Read and Restate

 **Situation** 
 Multiple source systems deliver scheduled batches of observations. Each observation records one entity at a site and time, with a signal type, source system and confidence.

**End goal** 
Analysts see the strongest entity pairs, understand why each pair was produced, and record a review decision without inspecting the raw source files.

### How
1. Validate and normalize the raw records, rejecting bad rows without failing the batch.
2. Pair two different active entities seen in the same batch, at the same site, within 30 minutes.
3. Score each match as evidence (base 40 plus bonuses), keep the best evidence per pair per batch, and aggregate across batches into a correlation score and strength.
4. Present pairs ranked by score, with their evidence, and let analysts record a review status and note.

#### Requirements to be a Pair

**Running Assumptions**

6.1.6 - Duplicates are identified by observation_id alone. I am not checking the rest of the row to compare. The first valid one in file order is kept. Later are counted then dropped.


### Required automated tests
- Canonical unordered pair creation. 
  - `test_pipeline.py::test_make_pairs`
- Exactly 10-minute and exactly 30-minute boundaries. 
  - `test_pipeline.py::test_pair_scores_time_boundary_10_minutes`
  - `test_pipeline.py::test_pair_scores_time_boundary_30_minutes`
  - `test_pipeline.py::test_make_pairs_time`
  - `test_pipeline.py::test_pair_10_min_boundary`
- No pair when the time difference exceeds 30 minutes. 
  - `test_pipeline.py::test_make_pairs_time`
  - `test_pipeline.py::test_pair_scores_time_boundary_30_minutes`
- Inactive entity exclusion. 
  - `test_pipeline.py::test_remove_inactive_entities`
  - `test_pipeline.py::test_remove_unknown_inactive_entities`
- Duplicate observation handling. 
  - `test_pipeline.py::test_deduplicate_observations`
- At least one invalid-record rejection. 
  - `test_entity_input.py::test_entity_reject`
  - `test_entity_input.py::test_entity_reject_active`
  - `test_pipeline.py::test_remove_unknown_entities`
- One known evidence-score calculation. 
  - `test_pipeline.py::test_pair_scores`
- Pair aggregation across two batches. 
  - `test_pipeline.py::test_evidence_count`
  - `test_pipeline.py::test_first_last_evidence_time`
- Deterministic tie-breaking for equal-scoring evidence. 
  - `test_pipeline.py::test_tie_breaking`