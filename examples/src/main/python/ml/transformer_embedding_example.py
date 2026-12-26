#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# $example on$
# This example requires torch, transformers, pandas, and pyarrow in each
# Spark Python environment. In a cluster, make the model files available to
# every executor or point MODEL_NAME at a shared, pre-staged model directory.
import os

import numpy as np

from pyspark.ml.functions import predict_batch_udf
from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, FloatType

MODEL_NAME = os.environ.get("MODEL_NAME", "sentence-transformers/all-MiniLM-L6-v2")


def make_embedding_fn():
    # The model and tokenizer are initialized once in each Python worker.
    import torch
    from transformers import AutoModel, AutoTokenizer

    tokenizer = AutoTokenizer.from_pretrained(MODEL_NAME)
    model = AutoModel.from_pretrained(MODEL_NAME)
    model.eval()

    def predict(texts: np.ndarray) -> np.ndarray:
        # predict_batch_udf passes one NumPy array for this inference batch.
        tokens = tokenizer(
            texts.tolist(),
            padding=True,
            truncation=True,
            return_tensors="pt",
        )

        with torch.inference_mode():
            token_embeddings = model(**tokens).last_hidden_state
            attention_mask = tokens["attention_mask"].unsqueeze(-1)
            summed_embeddings = (token_embeddings * attention_mask).sum(axis=1)
            token_counts = attention_mask.sum(axis=1).clamp(min=1)
            sentence_embeddings = summed_embeddings / token_counts
            sentence_embeddings = torch.nn.functional.normalize(
                sentence_embeddings, p=2, dim=1
            )

        return sentence_embeddings.numpy().astype(np.float32)

    return predict


if __name__ == "__main__":
    spark = SparkSession.builder.appName("TransformerEmbeddingExample").getOrCreate()

    reviews = spark.createDataFrame(
        [
            (1, "The service was quick and the food was excellent."),
            (2, "The meal arrived cold, and the staff were unhelpful."),
            (3, "A pleasant dinner with friendly service."),
        ],
        ["id", "text"],
    )

    # batch_size controls model memory use; Spark partitions control parallelism.
    embed = predict_batch_udf(
        make_embedding_fn,
        return_type=ArrayType(FloatType()),
        batch_size=8,
    )

    embedded_reviews = reviews.withColumn("embedding", embed("text"))
    embedded_reviews.show(truncate=40)

    spark.stop()
# $example off$
