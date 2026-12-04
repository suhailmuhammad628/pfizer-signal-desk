# mr_reaction_count.py
# This Python file is the MapReduce (mrjob) version of a simple question on the bronze JSON:
# how many reports mention each reaction (MedDRA preferred term)? It works like word count:
# the mapper emits (reaction, 1) once per report, and the combiner and reducer add them up.
# Run on the EMR primary node (spark_reaction_count.py does the same count in Spark):
#   pip3 install --user mrjob
#   python3 mr_reaction_count.py -r hadoop --output-dir hdfs:///user/hadoop/mr_reactions \
#       's3://isom671-faers-suhail/bronze/faers/year=2025/quarter=*/*.jsonl.gz'

import json
from mrjob.job import MRJob


class MRReactionCount(MRJob):

    def mapper(self, _, line):
        report = json.loads(line)
        terms = set()
        for reaction in report.get("patient", {}).get("reaction", []):
            term = reaction.get("reactionmeddrapt")
            if term:
                terms.add(term)
        for term in terms:      # a report counts once per reaction term
            yield term, 1

    def combiner(self, term, counts):
        yield term, sum(counts)

    def reducer(self, term, counts):
        yield term, sum(counts)


if __name__ == "__main__":
    MRReactionCount.run()
