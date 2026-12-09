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
