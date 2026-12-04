# Reference and scoring protocol

Define this protocol before collecting final scores. The initial per-drug top-two sample is for pipeline review, not proof of generalization across all signals.

## Reference label status

- **labeled**: a reviewed, correctly matched selected label/version contains direct evidence for the reaction or a predefined accepted equivalent; retain its source and quotation.
- **not_labeled**: manual review of the predefined relevant source scope finds no mention of the reaction or accepted equivalent. State that scope and date; retrieval failure alone cannot establish absence.
- **uncertain**: the available evidence, terminology equivalence, product/formulation match, or version match is insufficient for a defensible decision.

References must be grounded in the full source text before using retrieval results to choose a configuration. For a positive retrieval reference, select a brief verbatim evidence clause and record label ID and normalized section name. The same exact evidence in another selected formulation is also accepted by the scorer.

## Open-answer quality rubric

1. **Incorrect**: the main claim is wrong or unsupported, or the source is for the wrong drug/product.
2. **Mostly inadequate**: some relevant content is present but major errors or unsupported claims prevent a reliable answer.
3. **Partly adequate**: the main direction is reasonable, but a substantive omission, ambiguity, or citation weakness remains.
4. **Good**: the answer is accurate and source-supported with only a minor omission or clarity issue.
5. **Excellent**: the answer is accurate, complete for the question, clearly cited, and appropriately handles source limitations and uncertainty.

## Independent raters

Inaya and Jerry score independently against the locked questions/reference key points. Preserve the original scores before discussion. Report Cohen's kappa for categorical label-status ratings and describe how disagreements were adjudicated using the source evidence. Keep open-answer quality scores separate and specify any additional agreement statistic used for them.

An LLM judge may provide an additional cross-check using written reference key points. It does not replace either human rater, and model/temperature/prompt/version should be recorded.

## What the current script does and does not score

`score_retrieval.py` measures whether the verified positive evidence clause appears within the first 1 or 3 retrieved chunks, and the reciprocal rank of its first hit. It refuses an unreviewed reference sheet. It does not assign safety causation, generate a final label status, judge medical advice, or calculate human agreement before human ratings exist.

For final reporting, include every tested configuration, winner/runner-up or a tie, measured margins, failure examples, model/input limits, tiny-fragment handling counts, runtime, and limitations. Explain any final configuration choice made on efficiency when retrieval scores are equal.
