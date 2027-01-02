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

import os
import shutil
import tempfile
import unittest
from contextlib import contextmanager

from pyspark.errors import PySparkTypeError, PySparkValueError
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    FileRef,
    FileType,
    FileTypeMode,
    IntegerType,
    LongType,
    MapType,
    Row,
    StringType,
    StructField,
    StructType,
    _acceptable_types,
    _make_type_verifier,
)
from pyspark.testing.sqlutils import ReusedSQLTestCase
from pyspark.testing.utils import (
    PySparkErrorTestUtils,
    have_pandas,
    have_pyarrow,
    pandas_requirement_message,
    pyarrow_requirement_message,
)

FILE_CONF = {"spark.sql.fileType.enabled": "true"}


class FileRefTests(PySparkErrorTestUtils, unittest.TestCase):
    """Unit tests for FileRef and the Python conversion methods of FileType. No JVM needed."""

    def test_file_ref_full_construction(self):
        ref = FileRef("s3://b/a.pdf", 0, 1024, "application/pdf", "ETAG:etag1")
        self.assertEqual(ref.uri, "s3://b/a.pdf")
        self.assertEqual(ref.offset, 0)
        self.assertEqual(ref.size, 1024)
        self.assertEqual(ref.content_type, "application/pdf")
        self.assertEqual(ref.checksum, "ETAG:etag1")
        self.assertIsNone(ref._inline)

    def test_file_ref_nullable_fields_default_to_none(self):
        ref = FileRef("/a.pdf")
        self.assertEqual(ref.uri, "/a.pdf")
        self.assertIsNone(ref.offset)
        self.assertIsNone(ref.size)
        self.assertIsNone(ref.content_type)
        self.assertIsNone(ref.checksum)

    def test_file_ref_uri_is_optional(self):
        # A FILE value may store its bytes inline instead of naming a file.
        ref = FileRef(None, None, 4, None, None, b"data")
        self.assertIsNone(ref.uri)
        self.assertEqual(ref.size, 4)
        self.assertEqual(ref, FileRef(None, None, 4, None, None, b"data"))
        self.assertNotEqual(ref, FileRef("/a.pdf", None, 4, None, None, b"data"))
        self.assertEqual(repr(ref), "FileRef(None, None, 4, None, None, inline=<4 bytes>)")

    def test_file_ref_uri_must_be_string_or_none(self):
        with self.assertRaises(PySparkTypeError) as ctx:
            FileRef(123)  # type: ignore[arg-type]
        self.check_error(
            exception=ctx.exception,
            errorClass="NOT_EXPECTED_TYPE",
            messageParameters={
                "arg_name": "uri",
                "expected_type": "str or None",
                "arg_type": "int",
            },
        )

    def test_file_ref_equality(self):
        a = FileRef("/a.pdf", 0, 1, "t", "e")
        self.assertEqual(a, FileRef("/a.pdf", 0, 1, "t", "e"))
        self.assertNotEqual(a, FileRef("/b.pdf", 0, 1, "t", "e"))
        self.assertNotEqual(a, FileRef("/a.pdf", 1, 1, "t", "e"))
        self.assertNotEqual(a, FileRef("/a.pdf", 0, 2, "t", "e"))
        self.assertNotEqual(a, FileRef("/a.pdf", 0, 1, "u", "e"))
        self.assertNotEqual(a, FileRef("/a.pdf", 0, 1, "t", "f"))
        # The inline bytes take part in equality, as in the JVM FileRef.
        self.assertNotEqual(a, FileRef("/a.pdf", 0, 1, "t", "e", b"x"))
        self.assertNotEqual(a, "/a.pdf")
        self.assertNotEqual(a, ("/a.pdf", 0, 1, "t", "e", None))
        self.assertNotEqual(a, {"uri": "/a.pdf"})

    def test_file_ref_hash(self):
        a = FileRef("/a.pdf", 0, 1, "t", "e", b"x")
        b = FileRef("/a.pdf", 0, 1, "t", "e", b"x")
        self.assertEqual(hash(a), hash(b))
        self.assertEqual(len({a, b}), 1)
        self.assertEqual(len({a, FileRef("/a.pdf", 0, 1, "t", "e")}), 2)

    def test_file_ref_repr(self):
        self.assertEqual(
            repr(FileRef("/a.pdf", 0, 1, "t", "e")), "FileRef('/a.pdf', 0, 1, 't', 'e')"
        )
        # The inline bytes can be large; they stay out of the repr, which shows only their
        # length, as the JVM FileRef.toString does.
        with_inline = FileRef("/a.pdf", 0, 1, "t", "e", b"xyz")
        self.assertEqual(repr(with_inline), "FileRef('/a.pdf', 0, 1, 't', 'e', inline=<3 bytes>)")
        self.assertEqual(str(with_inline), repr(with_inline))
        # Without inline bytes, the repr has no inline marker.
        self.assertEqual(
            repr(FileRef("/a.pdf", 0, 1, "t", "e")), "FileRef('/a.pdf', 0, 1, 't', 'e')"
        )

    def test_file_type_fields(self):
        self.assertEqual(
            FileType.FIELDS, ("uri", "offset", "size", "content_type", "checksum", "inline")
        )

    def test_file_type_needs_conversion(self):
        self.assertTrue(FileType().needConversion())
        self.assertTrue(FileType.external().needConversion())

    def test_to_internal_roundtrip(self):
        for ft in (FileType(), FileType.external()):
            ref = FileRef("/a.pdf", 0, 100, "application/pdf", "ETAG:etag")
            internal = ft.toInternal(ref)
            # A tuple, not a dict: the JVM sees a tuple as an array and a dict as a map.
            self.assertIsInstance(internal, tuple)
            self.assertEqual(internal, ("/a.pdf", 0, 100, "application/pdf", "ETAG:etag", None))
            self.assertEqual(ft.fromInternal(internal), ref)

    def test_to_internal_nulls_and_inline(self):
        ft = FileType.external()
        self.assertEqual(ft.toInternal(FileRef("/a.pdf")), ("/a.pdf", None, None, None, None, None))
        self.assertIsNone(ft.toInternal(None))
        self.assertIsNone(ft.fromInternal(None))
        inline = FileRef(None, None, 3, None, None, b"abc")
        self.assertEqual(ft.toInternal(inline), (None, None, 3, None, None, b"abc"))
        self.assertEqual(ft.fromInternal(ft.toInternal(inline)), inline)

    def test_to_internal_rejects_non_file_ref(self):
        for bad in ("/a.pdf", 1, {"uri": "/a.pdf"}, ("/a.pdf", 0, 1, "t", "e", None)):
            with self.assertRaises(PySparkValueError) as ctx:
                FileType().toInternal(bad)
            self.check_error(
                exception=ctx.exception,
                errorClass="MALFORMED_FILE_REF.WRONG_TYPE",
                messageParameters={"expected": "FileRef", "actualType": type(bad).__name__},
            )

    def test_from_internal_file_ref_passes_through(self):
        ref = FileRef("/a.pdf")
        self.assertIs(FileType().fromInternal(ref), ref)

    def test_from_internal_accepts_row_and_list(self):
        expected = FileRef("/a.pdf", 0, 10, "text/plain", "e", b"i")
        values = ("/a.pdf", 0, 10, "text/plain", "e", b"i")
        self.assertEqual(FileType().fromInternal(Row(*values)), expected)
        self.assertEqual(FileType().fromInternal(list(values)), expected)

    def test_from_internal_bytearray_inline_is_hashable(self):
        # The classic pickle path delivers inline bytes as a bytearray under
        # spark.sql.execution.pyspark.binaryAsBytes=false.
        ref = FileType().fromInternal((None, None, 1, None, None, bytearray(b"x")))
        expected = FileRef(None, None, 1, None, None, b"x")
        self.assertEqual(ref, expected)
        self.assertEqual(hash(ref), hash(expected))
        self.assertIsInstance(ref._inline, bytes)

    def test_from_internal_accepts_dict(self):
        # A direct caller of fromInternal may pass a dict keyed by field name.
        ref = FileType.external().fromInternal(
            {
                "uri": "/a.pdf",
                "offset": 0,
                "size": 10,
                "content_type": "text/plain",
                "checksum": "e",
                "inline": None,
            }
        )
        self.assertEqual(ref, FileRef("/a.pdf", 0, 10, "text/plain", "e"))
        self.assertEqual(FileType().fromInternal({"uri": "/a.pdf"}), FileRef("/a.pdf"))

    def test_from_internal_accepts_null_uri(self):
        internal = (None, None, 4, None, None, b"data")
        expected = FileRef(*internal)
        ft = FileType.external()
        self.assertEqual(ft.fromInternal(internal), expected)
        self.assertEqual(ft.fromInternal(dict(zip(FileType.FIELDS, internal))), expected)

    def test_from_internal_rejects_wrong_arity(self):
        with self.assertRaises(PySparkValueError) as ctx:
            FileType().fromInternal(("/a.pdf", 1, "text/plain"))
        self.check_error(
            exception=ctx.exception,
            errorClass="MALFORMED_FILE_REF.WRONG_ARITY",
            messageParameters={"expected": "6", "actual": "3"},
        )

    def test_from_internal_rejects_missing_uri_key(self):
        with self.assertRaises(PySparkValueError) as ctx:
            FileType().fromInternal({})
        self.check_error(
            exception=ctx.exception,
            errorClass="MALFORMED_FILE_REF.MISSING_URI_KEY",
            messageParameters={},
        )

    def test_from_internal_rejects_non_string_uri(self):
        for bad in ({"uri": 123}, (123, None, None, None, None, None)):
            with self.assertRaises(PySparkValueError) as ctx:
                FileType().fromInternal(bad)
            self.check_error(
                exception=ctx.exception,
                errorClass="MALFORMED_FILE_REF.URI_NOT_STRING",
                messageParameters={"actualType": "int"},
            )

    def test_acceptable_types_and_verifier(self):
        self.assertEqual(_acceptable_types[FileType], (FileRef,))
        verify = _make_type_verifier(FileType())
        verify(FileRef("/a.pdf"))
        verify(None)
        for bad in ("/a.pdf", 1, ("/a.pdf", None, None, None, None, None)):
            with self.assertRaises(Exception):
                verify(bad)
        with self.assertRaises(Exception):
            _make_type_verifier(FileType(), nullable=False)(None)
        # FILE nested in a struct, array and map.
        schema = StructType(
            [
                StructField("a", FileType.external()),
                StructField("b", ArrayType(FileType())),
                StructField("c", MapType(StringType(), FileType())),
            ]
        )
        ref = FileRef("/a.pdf")
        _make_type_verifier(schema)((ref, [ref, None], {"k": ref}))
        with self.assertRaises(Exception):
            _make_type_verifier(schema)((ref, ["/a.pdf"], {}))

    def test_verifier_checks_field_types(self):
        verify = _make_type_verifier(FileType())
        verify(FileRef("s3://bucket/a.pdf"))
        verify(FileRef("s3://bucket/a.pdf", 0, 1024, "application/pdf", "ETAG:1"))
        verify(FileRef(None, None, 4, None, None, b"data"))
        verify(FileRef(None, None, 4, None, None, bytearray(b"data")))

        def with_field(name, value):
            ref = FileRef("s3://bucket/a.pdf")
            setattr(ref, name, value)
            return ref

        # A float, str or bool offset or size would become NULL in the JVM.
        for name in ("offset", "size"):
            for bad in (1024.0, "1024", True):
                with self.assertRaises(PySparkTypeError, msg=f"{name}={bad!r}") as ctx:
                    verify(with_field(name, bad))
                self.assertIn(name, str(ctx.exception))
        for name in ("content_type", "checksum", "uri"):
            for bad in (1, b"x"):
                with self.assertRaises(PySparkTypeError, msg=f"{name}={bad!r}"):
                    verify(with_field(name, bad))
        for bad in (1, "text"):
            with self.assertRaises(PySparkTypeError):
                verify(with_field("_inline", bad))
        with self.assertRaises(PySparkValueError):
            verify(with_field("size", 2**70))
        # The fields of a FILE nested in a struct are checked too.
        nested = _make_type_verifier(StructType([StructField("f", FileType())]))
        nested((FileRef("s3://bucket/a.pdf", 0, 3),))
        with self.assertRaises(PySparkTypeError):
            nested((with_field("size", 3.0),))

    def test_file_ref_in_closure_pickles(self):
        # A FileRef captured by a UDF closure travels through cloudpickle.
        import copy
        import pickle

        from pyspark import cloudpickle

        ref = FileRef("/a.pdf", 0, 10, "text/plain", "e", b"inline")
        for loaded in (
            pickle.loads(pickle.dumps(ref)),
            cloudpickle.loads(cloudpickle.dumps(ref)),
            copy.copy(ref),
            copy.deepcopy(ref),
        ):
            self.assertEqual(loaded, ref)
            self.assertEqual(loaded._inline, b"inline")

    def test_struct_to_internal_rejects_bare_file_ref(self):
        ref = FileRef("s3://bucket/a.pdf")
        # A struct whose fields need conversion, and one whose fields do not.
        for schema in (
            StructType([StructField("f", FileType())]),
            StructType([StructField("uri", StringType())]),
        ):
            with self.assertRaisesRegex(PySparkValueError, "Rows cannot be of type FileRef"):
                schema.toInternal(ref)
        self.assertEqual(
            StructType([StructField("uri", StringType())]).toInternal(Row(uri="a")), ("a",)
        )

    def test_infer_file_type(self):
        from pyspark.sql.types import _infer_schema, _infer_type

        ref = FileRef("s3://bucket/a.pdf")
        self.assertEqual(_infer_type(ref), FileType())
        self.assertEqual(_infer_type([ref]), ArrayType(FileType()))
        self.assertEqual(_infer_schema((1, ref), names=["id", "f"])["f"].dataType, FileType())

    @unittest.skipIf(not have_pandas, pandas_requirement_message)
    def test_first_present_position_caps_the_slice(self):
        import numpy as np
        import pandas as pd

        from pyspark.sql.pandas.types import _FIRST_PRESENT_MAX_SLICE, _first_present_position

        checked = []

        def is_present(values):
            checked.append(len(values))
            return ~pd.isna(values)

        n, first = 1_000_000, 349_526
        values = np.array([None] * first + ["x"] * (n - first), dtype=object)
        self.assertEqual(_first_present_position(is_present, values), first)
        self.assertLess(sum(checked), first + _FIRST_PRESENT_MAX_SLICE)
        for case in ([], [None, None], ["x"], [None, "x"], [None] * 100 + ["x"]):
            values = np.array(case, dtype=object)
            expected = next((i for i, v in enumerate(case) if v is not None), None)
            checked.clear()
            self.assertEqual(_first_present_position(is_present, values), expected)
        self.assertEqual(checked, [1, 4, 16, 64, 16])


@unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
class FileTypeArrowTypeTests(PySparkErrorTestUtils, unittest.TestCase):
    """The Arrow type of FILE, and the converters between FileRef and Arrow."""

    def _children(self, at):
        return [(f.name, f.type, f.nullable) for f in at]

    def test_to_arrow_type_shape(self):
        import pyarrow as pa

        from pyspark.sql.pandas.types import to_arrow_type

        for mode in FileTypeMode:
            at = to_arrow_type(FileType(mode))
            self.assertTrue(pa.types.is_struct(at))
            self.assertEqual(
                self._children(at),
                [
                    ("uri", pa.string(), True),
                    ("offset", pa.int64(), True),
                    ("size", pa.int64(), True),
                    ("content_type", pa.string(), True),
                    ("checksum", pa.string(), True),
                    ("inline", pa.binary(), True),
                ],
            )
            self.assertEqual(
                at.field("uri").metadata,
                {b"file": b"true", b"file_mode": mode.value.encode("utf-8")},
            )
            for name in FileType.FIELDS[1:]:
                self.assertFalse(at.field(name).metadata)

    def test_to_arrow_type_large_types(self):
        import pyarrow as pa

        from pyspark.sql.pandas.types import to_arrow_type

        at = to_arrow_type(FileType(), prefers_large_types=True)
        self.assertEqual(at.field("uri").type, pa.large_string())
        self.assertEqual(at.field("content_type").type, pa.large_string())
        self.assertEqual(at.field("checksum").type, pa.large_string())
        self.assertEqual(at.field("inline").type, pa.large_binary())
        self.assertEqual(at.field("offset").type, pa.int64())
        from pyspark.sql.pandas.types import from_arrow_type

        self.assertEqual(from_arrow_type(at), FileType())

    def test_arrow_type_roundtrip(self):
        from pyspark.sql.pandas.types import (
            from_arrow_schema,
            from_arrow_type,
            to_arrow_schema,
            to_arrow_type,
        )

        for large in (False, True):
            for ft in (FileType(), FileType.external()):
                self.assertEqual(from_arrow_type(to_arrow_type(ft, prefers_large_types=large)), ft)
            schema = StructType(
                [
                    StructField("a", FileType.external()),
                    StructField("b", FileType()),
                    StructField("c", ArrayType(FileType.external())),
                    StructField("d", MapType(StringType(), FileType())),
                    StructField("e", StructType([StructField("x", FileType.external())])),
                    StructField("f", StringType()),
                ]
            )
            arrow_schema = to_arrow_schema(schema, timezone="UTC", prefers_large_types=large)
            back = from_arrow_schema(arrow_schema)
            for name in "abcde":
                self.assertEqual(back[name].dataType, schema[name].dataType, name)

    def test_from_arrow_type_is_strict(self):
        import pyarrow as pa

        from pyspark.sql.pandas.types import from_arrow_type, to_arrow_type

        canonical = to_arrow_type(FileType.external())
        self.assertEqual(from_arrow_type(canonical), FileType.external())

        def is_plain_struct(at):
            self.assertIsInstance(from_arrow_type(at), StructType)

        fields = list(canonical)
        # Reordered children.
        is_plain_struct(pa.struct([fields[1], fields[0]] + fields[2:]))
        # An extra child.
        is_plain_struct(pa.struct(fields + [pa.field("extra", pa.int32())]))
        # A missing child.
        is_plain_struct(pa.struct(fields[:-1]))
        # The tag is missing.
        untagged = [pa.field("uri", pa.string())] + fields[1:]
        is_plain_struct(pa.struct(untagged))
        # A tag with another value.
        wrong_tag = [pa.field("uri", pa.string(), metadata={b"file": b"false"})] + fields[1:]
        is_plain_struct(pa.struct(wrong_tag))
        # A wrong child type.
        wrong_type = fields[:1] + [pa.field("offset", pa.int32())] + fields[2:]
        is_plain_struct(pa.struct(wrong_type))
        wrong_inline = fields[:-1] + [pa.field("inline", pa.string())]
        is_plain_struct(pa.struct(wrong_inline))
        # Each of uri, size, content_type and checksum with a wrong type.
        for index, wrong in ((0, pa.int64()), (2, pa.int32()), (3, pa.int32()), (4, pa.int32())):
            changed = list(fields)
            changed[index] = pa.field(fields[index].name, wrong, metadata=fields[index].metadata)
            is_plain_struct(pa.struct(changed))
        # A child that is not nullable.
        for index in range(len(fields)):
            changed = list(fields)
            changed[index] = fields[index].with_nullable(False)
            is_plain_struct(pa.struct(changed))

    def test_from_arrow_type_mode_tag(self):
        import pyarrow as pa

        from pyspark.sql.pandas.types import from_arrow_type, to_arrow_type

        fields = list(to_arrow_type(FileType.external()))
        # Without the mode, the FILE is UNKNOWN.
        no_mode = [pa.field("uri", pa.string(), metadata={b"file": b"true"})] + fields[1:]
        self.assertEqual(from_arrow_type(pa.struct(no_mode)), FileType())
        # An unrecognized mode is UNKNOWN too.
        bad_mode = [
            pa.field("uri", pa.string(), metadata={b"file": b"true", b"file_mode": b"other"})
        ] + fields[1:]
        self.assertEqual(from_arrow_type(pa.struct(bad_mode)), FileType())

    def test_local_data_to_arrow_conversion(self):
        from pyspark.sql.conversion import LocalDataToArrowConversion

        schema = StructType(
            [
                StructField("f", FileType.external()),
                StructField("arr", ArrayType(FileType())),
                StructField("m", MapType(StringType(), FileType())),
                StructField("s", StructType([StructField("x", FileType())])),
            ]
        )
        ref = FileRef("/a.pdf", 0, 10, "text/plain", "e", b"i")
        data = [
            (ref, [ref, None], {"k": ref}, Row(x=ref)),
            (None, None, None, None),
        ]
        table = LocalDataToArrowConversion.convert(data, schema, use_large_var_types=False)
        expected = {
            "uri": "/a.pdf",
            "offset": 0,
            "size": 10,
            "content_type": "text/plain",
            "checksum": "e",
            "inline": b"i",
        }
        self.assertEqual(
            table.to_pydict(),
            {
                "f": [expected, None],
                "arr": [[expected, None], None],
                "m": [[("k", expected)], None],
                "s": [{"x": expected}, None],
            },
        )

    def test_local_data_to_arrow_conversion_errors(self):
        from pyspark.sql.conversion import LocalDataToArrowConversion

        schema = StructType([StructField("f", FileType())])
        with self.assertRaises(PySparkValueError) as ctx:
            LocalDataToArrowConversion.convert([("/a.pdf",)], schema, use_large_var_types=False)
        self.check_error(
            exception=ctx.exception,
            errorClass="MALFORMED_FILE_REF.WRONG_TYPE",
            messageParameters={"expected": "FileRef", "actualType": "str"},
        )
        not_null = StructType([StructField("f", FileType(), nullable=False)])
        with self.assertRaises(PySparkValueError):
            LocalDataToArrowConversion.convert([(None,)], not_null, use_large_var_types=False)

    def test_arrow_table_to_rows_conversion(self):
        from pyspark.sql.conversion import ArrowTableToRowsConversion, LocalDataToArrowConversion

        schema = StructType(
            [
                StructField("f", FileType.external()),
                StructField("arr", ArrayType(FileType())),
                StructField("m", MapType(StringType(), FileType())),
                StructField("s", StructType([StructField("x", FileType())])),
            ]
        )
        ref = FileRef("/a.pdf", 0, 10, "text/plain", "e", b"i")
        no_uri = FileRef(None, None, 3, None, None, b"abc")
        data = [
            (ref, [ref, None], {"k": no_uri}, Row(x=ref)),
            (None, None, None, None),
        ]
        for large in (False, True):
            table = LocalDataToArrowConversion.convert(data, schema, use_large_var_types=large)
            rows = ArrowTableToRowsConversion.convert(table, schema)
            self.assertEqual(rows[0].f, ref)
            self.assertEqual(rows[0].arr, [ref, None])
            self.assertEqual(rows[0].m, {"k": no_uri})
            self.assertEqual(rows[0].s.x, ref)
            self.assertEqual([c for c in rows[1]], [None, None, None, None])

    def test_arrow_table_to_rows_conversion_errors(self):
        import pyarrow as pa

        from pyspark.sql.conversion import ArrowTableToRowsConversion

        schema = StructType([StructField("f", FileType())])
        bad = pa.table({"f": pa.array([123])})
        with self.assertRaises(PySparkValueError) as ctx:
            ArrowTableToRowsConversion.convert(bad, schema)
        self.assertEqual(ctx.exception.getCondition(), "MALFORMED_FILE_REF.WRONG_TYPE")

    @unittest.skipIf(not have_pandas, pandas_requirement_message)
    def test_pandas_converters(self):
        import pandas as pd

        from pyspark.sql.pandas.types import (
            _create_converter_from_pandas,
            _create_converter_to_pandas,
        )

        ref = FileRef("/a.pdf", 0, 10, "text/plain", "e", b"i")
        to_pandas = _create_converter_to_pandas(FileType(), nullable=True)
        from_pandas = _create_converter_from_pandas(FileType(), timezone="UTC")

        # FileRef passes through, None stays None.
        out = to_pandas(pd.Series([ref, None], dtype=object))
        self.assertEqual(out.tolist(), [ref, None])
        # A dict from Arrow is a FileRef. Without integer_object_nulls, pandas gives int64 fields
        # that hold nulls as floats; numpy ints are converted too.
        import numpy as np

        raw = {
            "uri": "/a.pdf",
            "offset": 5.0,
            "size": np.int64(7),
            "content_type": None,
            "checksum": None,
            "inline": None,
        }
        converted = to_pandas(pd.Series([raw], dtype=object)).tolist()[0]
        self.assertEqual(converted, FileRef("/a.pdf", 5, 7))
        self.assertIs(type(converted.offset), int)
        self.assertIs(type(converted.size), int)
        with self.assertRaises(PySparkValueError) as ctx:
            to_pandas(pd.Series(["/a.pdf"], dtype=object))
        self.assertEqual(ctx.exception.getCondition(), "MALFORMED_FILE_REF.WRONG_TYPE")

        back = from_pandas(pd.Series([ref, None, {"uri": "/b"}], dtype=object)).tolist()
        self.assertEqual(
            back,
            [
                {
                    "uri": "/a.pdf",
                    "offset": 0,
                    "size": 10,
                    "content_type": "text/plain",
                    "checksum": "e",
                    "inline": b"i",
                },
                None,
                {"uri": "/b"},
            ],
        )
        with self.assertRaises(PySparkValueError) as ctx:
            from_pandas(pd.Series([1], dtype=object))
        self.assertEqual(ctx.exception.getCondition(), "MALFORMED_FILE_REF.WRONG_TYPE")

    @unittest.skipIf(not have_pandas, pandas_requirement_message)
    def test_arrow_to_pandas_conversion_uses_the_legacy_route(self):
        # FILE is not a numpy-convertible type, also not as a field of a struct.
        from pyspark.sql.conversion import ArrowToPandasConversion, LocalDataToArrowConversion

        ref = FileRef("/a.pdf", 0, 10, "text/plain", "e", b"i")
        schema = StructType(
            [
                StructField("f", FileType()),
                StructField("s", StructType([StructField("x", FileType())])),
            ]
        )
        table = LocalDataToArrowConversion.convert(
            [(ref, Row(x=ref)), (None, None)], schema, use_large_var_types=False
        )
        for df_for_struct in (False, True):
            self.assertFalse(
                ArrowToPandasConversion._prefer_convert_numpy(schema[0].dataType, df_for_struct)
            )
            f, s = ArrowToPandasConversion.to_pandas(
                table.to_batches()[0],
                timezone="UTC",
                schema=schema,
                struct_in_pandas="dict",
                df_for_struct=df_for_struct,
            )
            self.assertEqual(f.tolist(), [ref, None])
            if df_for_struct:
                self.assertEqual(s["x"].tolist(), [ref, None])
            else:
                self.assertEqual(s.tolist(), [{"x": ref}, None])

    def test_cached_input_converters_keyed_on_struct_type(self):
        import pyarrow as pa

        from pyspark.sql.conversion import StatefulRowArrowConversion
        from pyspark.sql.pandas.types import to_arrow_type

        file_type = to_arrow_type(FileType())
        data_type = pa.struct([("id", pa.int64()), ("f", file_type)])
        ref = {"uri": "s3://b/a", "offset": None, "size": None}
        ref.update({"content_type": None, "checksum": None, "inline": None})
        column = pa.array([{"id": 1, "f": ref}, {"id": 2, "f": None}], type=data_type)
        sink = pa.BufferOutputStream()
        schema = pa.schema([("data", data_type)])
        with pa.ipc.new_stream(sink, schema) as writer:
            for _ in range(3):
                writer.write_batch(pa.record_batch([column], schema=schema))
        batches = list(pa.ipc.open_stream(sink.getvalue()))

        converters_for = StatefulRowArrowConversion.cached_input_converters()
        first = converters_for(batches[0].column(0).type)
        self.assertIsNotNone(first)
        for batch in batches[1:]:
            self.assertIs(converters_for(batch.column(0).type), first)
        # Keyed on a struct type, they convert as the converters built from the column types.
        by_schema = StatefulRowArrowConversion.input_converters(pa.schema(list(data_type)).types)
        for value in column.to_pylist():
            values = [value["id"], value["f"]]
            self.assertEqual(
                StatefulRowArrowConversion.convert_row(first, values),
                StatefulRowArrowConversion.convert_row(by_schema, values),
            )
        self.assertEqual(
            StatefulRowArrowConversion.convert_row(first, [1, ref])[1], FileRef("s3://b/a")
        )
        # A different struct type builds new converters.
        other = converters_for(pa.struct([("id", pa.int64())]))
        self.assertIsNone(other)
        self.assertIsNot(converters_for(batches[0].column(0).type), other)


class FileTypeValueTestsMixin:
    """FILE values through the DataFrame APIs. Runs on classic and Spark Connect."""

    def _file_schema(self, mode=None):
        return StructType(
            [
                StructField("id", IntegerType()),
                StructField("f", FileType(mode or FileTypeMode.UNKNOWN)),
            ]
        )

    def _refs(self):
        return [
            FileRef("s3://bucket/a.pdf", 0, 1024, "application/pdf", "ETAG:1"),
            FileRef("file:///tmp/b.bin", None, 7, None, None),
            None,
        ]

    def test_create_dataframe_and_collect(self):
        refs = self._refs()
        with self.sql_conf(FILE_CONF):
            for schema in (self._file_schema(), self._file_schema(FileTypeMode.EXTERNAL)):
                df = self.spark.createDataFrame(list(enumerate(refs)), schema)
                self.assertEqual(df.schema["f"].dataType, schema["f"].dataType)
                self.assertEqual([r.f for r in df.collect()], refs)
                self.assertEqual(df.first().f, refs[0])
                self.assertEqual([r.f for r in df.take(2)], refs[:2])
                self.assertEqual([r.f for r in df.toLocalIterator()], refs)

    def test_create_dataframe_from_rows_and_lists(self):
        ref = FileRef("s3://bucket/a.pdf", 0, 10, "text/plain", "e")
        with self.sql_conf(FILE_CONF):
            for data in ([(1, ref)], [Row(id=1, f=ref)], [[1, ref]]):
                df = self.spark.createDataFrame(data, self._file_schema())
                self.assertEqual(df.collect()[0].f, ref)

    def test_create_dataframe_verify_schema(self):
        with self.sql_conf(FILE_CONF):
            with self.assertRaises(Exception):
                self.spark.createDataFrame([(1, "s3://bucket/a.pdf")], self._file_schema())

    def test_fields_of_file_values(self):
        from pyspark.sql import functions as sf

        refs = self._refs()
        with self.sql_conf(FILE_CONF):
            df = self.spark.createDataFrame(list(enumerate(refs)), self._file_schema())
            rows = df.select(
                "id",
                sf.col("f.uri").alias("uri"),
                sf.col("f.size").alias("size"),
                sf.col("f.content_type").alias("ct"),
            ).collect()
            self.assertEqual(
                [tuple(r) for r in rows],
                [
                    (0, "s3://bucket/a.pdf", 1024, "application/pdf"),
                    (1, "file:///tmp/b.bin", 7, None),
                    (2, None, None, None),
                ],
            )
            self.assertEqual(df.filter(sf.col("f.size") > 100).count(), 1)

    def test_nested_file_values(self):
        ref = FileRef("s3://bucket/a.pdf", 0, 10, "text/plain", "e")
        other = FileRef("s3://bucket/b.pdf")
        schema = StructType(
            [
                StructField(
                    "s", StructType([StructField("x", FileType()), StructField("n", IntegerType())])
                ),
                StructField("a", ArrayType(FileType())),
                StructField("m", MapType(StringType(), FileType())),
                StructField("e", FileType.external()),
            ]
        )
        data = [
            (Row(x=ref, n=1), [ref, None, other], {"k": ref, "l": other}, ref),
            (None, None, None, None),
        ]
        with self.sql_conf(FILE_CONF):
            df = self.spark.createDataFrame(data, schema)
            rows = df.collect()
            self.assertEqual(rows[0].s.x, ref)
            self.assertEqual(rows[0].s.n, 1)
            self.assertEqual(rows[0].a, [ref, None, other])
            self.assertEqual(rows[0].m, {"k": ref, "l": other})
            self.assertEqual(rows[0].e, ref)
            self.assertEqual([c for c in rows[1]], [None, None, None, None])

    def test_file_values_from_parquet_and_inline(self):
        # FILE values with no uri (a value written by another Parquet producer). Each value
        # converts on its own, so a value that cannot be read still comes back.
        fields = StructType(
            [
                StructField("uri", StringType()),
                StructField("offset", LongType()),
                StructField("size", LongType()),
                StructField("content_type", StringType()),
                StructField("checksum", StringType()),
                StructField("inline", BinaryType()),
            ]
        )
        rows = [
            (1, (None, None, 12, None, None, b"inline bytes")),
            (2, ("s3://bucket/a.bin", None, 4, "text/plain", None, None)),
            (3, (None, None, 4, None, None, None)),
            (4, None),
        ]
        expected = [
            FileRef(None, None, 12, None, None, b"inline bytes"),
            FileRef("s3://bucket/a.bin", None, 4, "text/plain", None, None),
            FileRef(None, None, 4, None, None, None),
            None,
        ]
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
        path = os.path.join(tmp, "file_values")
        with self.sql_conf(FILE_CONF):
            plain = StructType([StructField("id", IntegerType()), StructField("f", fields)])
            self.spark.createDataFrame(rows, plain).write.parquet(path)
            df = self.spark.read.schema(self._file_schema(FileTypeMode.EXTERNAL)).parquet(path)
            self.assertEqual([r.f for r in df.orderBy("id").collect()], expected)

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_to_pandas(self):
        refs = self._refs()
        with self.sql_conf(FILE_CONF):
            df = self.spark.createDataFrame(list(enumerate(refs)), self._file_schema())
            for arrow in ("true", "false"):
                with self.sql_conf(
                    {
                        "spark.sql.execution.arrow.pyspark.enabled": arrow,
                        "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
                    }
                ):
                    pdf = df.toPandas()
                    self.assertEqual(pdf["f"].tolist(), refs, arrow)
                    for ref in pdf["f"]:
                        if ref is not None:
                            self.assertIs(type(ref), FileRef)
                            self.assertTrue(ref.size is None or type(ref.size) is int)

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_create_dataframe_from_pandas(self):
        import pandas as pd

        refs = self._refs()
        pdf = pd.DataFrame({"id": [0, 1, 2], "f": refs})
        with self.sql_conf(FILE_CONF):
            for arrow in ("true", "false"):
                with self.sql_conf(
                    {
                        "spark.sql.execution.arrow.pyspark.enabled": arrow,
                        "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
                    }
                ):
                    # Explicit schema.
                    df = self.spark.createDataFrame(pdf, self._file_schema(FileTypeMode.EXTERNAL))
                    self.assertEqual(df.schema["f"].dataType, FileType.external())
                    self.assertEqual([r.f for r in df.collect()], refs, arrow)
                    if arrow == "true":
                        # Dicts keyed by the FILE fields are accepted for a FILE column too.
                        as_dict = pd.DataFrame(
                            {"id": [0], "f": [{"uri": "s3://bucket/a.pdf", "size": 3}]}
                        )
                        df = self.spark.createDataFrame(as_dict, self._file_schema())
                        self.assertEqual(df.collect()[0].f, FileRef("s3://bucket/a.pdf", None, 3))

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_create_dataframe_from_pandas_infers_file_columns(self):
        import pandas as pd

        refs = [None, FileRef("s3://bucket/a.pdf", 0, 1024, "application/pdf", "ETAG:1"), None]
        pdf = pd.DataFrame({"id": [0, 1, 2], "f": refs})
        with self.sql_conf(
            {
                **FILE_CONF,
                "spark.sql.execution.arrow.pyspark.enabled": "true",
                "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
            }
        ):
            df = self.spark.createDataFrame(pdf)
            # The mode of an inferred FILE column is unknown.
            self.assertEqual(df.schema["f"].dataType, FileType())
            self.assertEqual([r.f for r in df.collect()], refs)

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_create_dataframe_from_pandas_infers_file_columns_by_position(self):
        import pandas as pd

        ref = FileRef("s3://bucket/a.pdf", 0, 1024, "application/pdf", "ETAG:1")
        arrow_conf = {
            **FILE_CONF,
            "spark.sql.execution.arrow.pyspark.enabled": "true",
            "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
        }
        with self.sql_conf(arrow_conf):
            # Integer labels, which are not names of the schema.
            df = self.spark.createDataFrame(pd.DataFrame([[1, ref]]))
            self.assertEqual(df.schema.fields[1].dataType, FileType())
            self.assertEqual(df.collect()[0][1], ref)
            # A list of names that renames the columns.
            pdf = pd.DataFrame({"a": [1], "b": [ref]})
            df = self.spark.createDataFrame(pdf, ["x", "y"])
            self.assertEqual(df.columns, ["x", "y"])
            self.assertEqual(df.schema["y"].dataType, FileType())
            self.assertEqual(df.collect()[0].y, ref)
            # A list of names that swaps the names of the columns.
            df = self.spark.createDataFrame(pdf, ["b", "a"])
            self.assertEqual(df.schema["a"].dataType, FileType())
            self.assertEqual(df.schema["b"].dataType, LongType())
            self.assertEqual(df.collect()[0].a, ref)
            # The caller's frame is not modified.
            self.assertIs(pdf["b"].iloc[0], ref)
            self.assertEqual(pdf["a"].tolist(), [1])

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_create_dataframe_from_pandas_infers_file_columns_as_dict_map(self):
        import pandas as pd

        ref = FileRef("s3://bucket/a.pdf", 0, 1024, "application/pdf", "ETAG:1")
        pdf = pd.DataFrame({"id": [0, 1], "f": [None, ref], "d": [{"k": 1}, {"k": 2}]})
        with self.sql_conf(
            {
                **FILE_CONF,
                "spark.sql.execution.arrow.pyspark.enabled": "true",
                "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
                "spark.sql.execution.pandas.inferPandasDictAsMap": "true",
            }
        ):
            df = self.spark.createDataFrame(pdf)
            self.assertEqual(df.schema["f"].dataType, FileType())
            self.assertIsInstance(df.schema["d"].dataType, MapType)
            self.assertEqual([r.f for r in df.orderBy("id").collect()], [None, ref])

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_create_dataframe_from_pandas_missing_markers(self):
        # pandas marks a missing entry of an object column with NaN, NaT or pd.NA, not only
        # None; each becomes a NULL FILE value, also nested in a column of arrays of FILE.
        import pandas as pd

        ref = FileRef("s3://bucket/a.pdf", 0, 1024)
        pdf = pd.DataFrame(
            {
                "id": [0, 1, 2, 3],
                "f": [ref, float("nan"), pd.NaT, pd.NA],
                "a": [[ref, float("nan")], None, [pd.NA], [ref]],
            }
        )
        schema = StructType(
            [
                StructField("id", IntegerType()),
                StructField("f", FileType()),
                StructField("a", ArrayType(FileType())),
            ]
        )
        with self.sql_conf(
            {
                **FILE_CONF,
                "spark.sql.execution.arrow.pyspark.enabled": "true",
                "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
            }
        ):
            df = self.spark.createDataFrame(pdf, schema)
            rows = df.orderBy("id").collect()
            self.assertEqual([r.f for r in rows], [ref, None, None, None])
            self.assertEqual([r.a for r in rows], [[ref, None], None, [None], [ref]])

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_create_dataframe_from_pandas_categorical_file_column(self):
        # A categorical FILE column is detected through its categories; the batch builder
        # casts it to its categories' dtype before the FILE converter runs, so its missing
        # entry arrives as NaN and becomes a NULL FILE value.
        import pandas as pd

        ref = FileRef("s3://bucket/a.pdf", 0, 1024)
        pdf = pd.DataFrame({"id": [0, 1, 2], "f": pd.Categorical([None, ref, ref])})
        with self.sql_conf(
            {
                **FILE_CONF,
                "spark.sql.execution.arrow.pyspark.enabled": "true",
                "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
            }
        ):
            df = self.spark.createDataFrame(pdf)
            self.assertEqual(df.schema["f"].dataType, FileType())
            self.assertEqual([r.f for r in df.orderBy("id").collect()], [None, ref, ref])

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_create_dataframe_from_pandas_without_file_columns_keeps_inference(self):
        import pandas as pd

        pdf = pd.DataFrame(
            {
                "cat": pd.Categorical(["a", "b", "a"]),
                "none": [None, None, None],
                "lead": [None, None, "x"],
                "d": [{"k": 1}, {"k": 2}, None],
                "ts": pd.to_datetime(["2020-01-01", "2020-01-02", "2020-01-03"]),
                "td": pd.to_timedelta([1, 2, 3], unit="s"),
            }
        )
        with self.sql_conf(
            {
                "spark.sql.execution.arrow.pyspark.enabled": "true",
                "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
            }
        ):
            df = self.spark.createDataFrame(pdf)
            self.assertEqual(df.schema["lead"].dataType, StringType())
            self.assertEqual(df.schema["cat"].dataType, StringType())
            self.assertFalse(any(isinstance(f.dataType, FileType) for f in df.schema.fields))
            self.assertEqual(df.count(), 3)

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_file_ref_column_detection_skips_extension_dtypes(self):
        import pandas as pd

        from pyspark.sql.pandas.types import _file_ref_column_positions

        ref = FileRef("/a.pdf")
        pdf = pd.DataFrame(
            {
                "s": pd.array(["a", None, "c"], dtype="string[pyarrow]"),
                "p": pd.period_range("2020-01-01", periods=3, freq="D"),
                "i": pd.interval_range(0, 3),
                "n": pd.array([1, None, 3], dtype="Int64"),
                "o": [None, ref, None],
                "c": pd.Categorical([None, ref, ref]),
                "sp": pd.arrays.SparseArray([None, ref, None], dtype=pd.SparseDtype(object)),
            }
        )
        # Record each Series converted to a numpy array. Only object columns and categorical
        # codes may be read; columns of other dtypes, such as sparse, string[pyarrow], period,
        # interval and Int64, are skipped from their dtype alone.
        read = []
        original = pd.Series.to_numpy

        def spy(series, *args, **kwargs):
            read.append(str(series.dtype))
            return original(series, *args, **kwargs)

        pd.Series.to_numpy = spy
        try:
            positions = _file_ref_column_positions(pdf)
        finally:
            pd.Series.to_numpy = original
        self.assertEqual(positions, [4, 5])
        # Only the object column and the categorical codes.
        self.assertEqual(sorted(read), ["int8", "object"])

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_create_dataframe_from_pandas_rejects_unknown_dict_keys(self):
        import pandas as pd

        with self.sql_conf(
            {
                **FILE_CONF,
                "spark.sql.execution.arrow.pyspark.enabled": "true",
                "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
            }
        ):
            for bad in ({"URI": "s3://bucket/a.pdf", "Size": 3}, {"url": "s3://bucket/a.pdf"}):
                with self.assertRaises(Exception) as ctx:
                    self.spark.createDataFrame(
                        pd.DataFrame({"f": [bad]}), StructType([StructField("f", FileType())])
                    ).collect()
                self.assertIn("MALFORMED_FILE_REF.UNKNOWN_FIELD", str(ctx.exception))
            # Dicts keyed by the FILE field names are accepted.
            df = self.spark.createDataFrame(
                pd.DataFrame({"f": [{"uri": "s3://bucket/a.pdf", "size": 3}]}),
                StructType([StructField("f", FileType())]),
            )
            self.assertEqual(df.collect()[0].f, FileRef("s3://bucket/a.pdf", None, 3))

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_arrow_batches_and_large_types(self):
        refs = self._refs() * 3
        for conf in (
            {"spark.sql.execution.arrow.maxRecordsPerBatch": "1"},
            {"spark.sql.execution.arrow.useLargeVarTypes": "true"},
            {"spark.sql.session.localRelationCacheThreshold": "0"},
            {
                "spark.sql.execution.arrow.useLargeVarTypes": "true",
                "spark.sql.execution.arrow.maxRecordsPerBatch": "2",
            },
        ):
            with self.sql_conf({**FILE_CONF, **conf}):
                df = self.spark.createDataFrame(list(enumerate(refs)), self._file_schema())
                self.assertEqual([r.f for r in df.orderBy("id").collect()], refs, conf)
                with self.sql_conf({"spark.sql.execution.arrow.pyspark.enabled": "true"}):
                    self.assertEqual(df.orderBy("id").toPandas()["f"].tolist(), refs, conf)

    def test_show_and_literal(self):
        from pyspark.sql import functions as sf

        with self.sql_conf(FILE_CONF):
            df = self.spark.createDataFrame(
                [(1, FileRef("s3://bucket/a.pdf", 0, 3))], self._file_schema()
            )
            df.show()
            # A FileRef is not a literal.
            with self.assertRaises(Exception):
                sf.lit(FileRef("s3://bucket/a.pdf"))
            # The session stays usable.
            self.assertEqual(df.count(), 1)

    # ==================== pandas and Arrow functions ====================

    def _ref_df(self, mode=FileTypeMode.EXTERNAL):
        refs = self._refs()
        return self.spark.createDataFrame(
            [(i, r) for i, r in enumerate(refs)], self._file_schema(mode)
        )

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_pandas_udf(self):
        import pandas as pd

        from pyspark.sql.functions import pandas_udf

        refs = self._refs()
        with self.sql_conf(FILE_CONF):
            df = self._ref_df()

            @pandas_udf("string")
            def uri(s: pd.Series) -> pd.Series:
                return s.map(lambda f: None if f is None else f.uri)

            @pandas_udf(FileType())
            def passthrough(s: pd.Series) -> pd.Series:
                assert all(f is None or isinstance(f, FileRef) for f in s)
                return s

            @pandas_udf(FileType())
            def make(s: pd.Series) -> pd.Series:
                return s.map(lambda i: FileRef(f"s3://bucket/m{i}.bin", None, i))

            rows = (
                df.select("id", uri("f").alias("u"), passthrough("f").alias("p"))
                .orderBy("id")
                .collect()
            )
            self.assertEqual([r.u for r in rows], [r.uri if r else None for r in refs])
            self.assertEqual([r.p for r in rows], refs)
            made = self.spark.range(3).select(make("id").alias("m")).orderBy("m.uri").collect()
            self.assertEqual(
                [r.m for r in made], [FileRef(f"s3://bucket/m{i}.bin", None, i) for i in range(3)]
            )

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_pandas_udf_iterator_and_nested(self):
        from typing import Iterator

        import pandas as pd

        from pyspark.sql.functions import pandas_udf

        ref = FileRef("s3://bucket/a.pdf", 0, 11, "application/pdf", "ETAG:1")
        with self.sql_conf(FILE_CONF):
            ret = StructType(
                [
                    StructField("f", FileType()),
                    StructField("a", ArrayType(FileType())),
                    StructField("m", MapType(StringType(), FileType())),
                ]
            )

            @pandas_udf(ret)
            def nested(it: Iterator[pd.Series]) -> Iterator[pd.DataFrame]:
                for s in it:
                    yield pd.DataFrame(
                        {
                            "f": [ref for _ in s],
                            "a": [[ref, None] for _ in s],
                            "m": [{"k": ref} for _ in s],
                        }
                    )

            row = self.spark.range(2).select(nested("id").alias("n")).collect()[0]
            self.assertEqual(row.n.f, ref)
            self.assertEqual(row.n.a, [ref, None])
            self.assertEqual(row.n.m, {"k": ref})

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_map_in_pandas_and_apply_in_pandas_with_file_external(self):
        refs = self._refs()
        with self.sql_conf(FILE_CONF):
            df = self._ref_df(FileTypeMode.EXTERNAL)

            def map_func(iterator):
                for pdf in iterator:
                    assert all(f is None or isinstance(f, FileRef) for f in pdf["f"])
                    yield pdf

            out = df.mapInPandas(map_func, df.schema)
            self.assertEqual(out.schema["f"].dataType, FileType.external())
            self.assertEqual([r.f for r in out.orderBy("id").collect()], refs)

            def group_func(pdf):
                return pdf

            grouped = df.groupBy("id").applyInPandas(group_func, df.schema)
            self.assertEqual([r.f for r in grouped.orderBy("id").collect()], refs)

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_pandas_function_file_result_missing_markers(self):
        # A pandas function that marks a missing FILE value with NaN, not with None.
        import pandas as pd

        ref = FileRef("s3://bucket/a.pdf", 0, 1024)
        with self.sql_conf(FILE_CONF):

            def map_func(iterator):
                for pdf in iterator:
                    yield pd.DataFrame(
                        {
                            "id": pdf["id"],
                            "f": [ref if id % 2 == 0 else float("nan") for id in pdf["id"]],
                        }
                    )

            out = self.spark.range(4).mapInPandas(
                map_func,
                StructType([StructField("id", LongType()), StructField("f", FileType())]),
            )
            self.assertEqual([r.f for r in out.orderBy("id").collect()], [ref, None, ref, None])

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_pandas_functions_returning_a_single_value_reject_file_external(self):
        import pandas as pd

        from pyspark.errors import AnalysisException
        from pyspark.sql.functions import PandasUDFType, pandas_udf

        with self.sql_conf(FILE_CONF):

            @pandas_udf(FileType.external())
            def scalar(s: pd.Series) -> pd.Series:
                return s

            with self.assertRaises(AnalysisException) as cm:
                self.spark.range(1).select(scalar("id")).collect()
            self.assertEqual(
                cm.exception.getCondition(), "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER"
            )

            @pandas_udf(FileType.external(), PandasUDFType.GROUPED_AGG)
            def agg(s: pd.Series):
                return None

            with self.assertRaises(AnalysisException) as cm:
                self.spark.range(1).groupBy("id").agg(agg("id")).collect()
            self.assertEqual(
                cm.exception.getCondition(), "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER"
            )

    @unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
    def test_arrow_udf_and_map_in_arrow(self):
        import pyarrow as pa

        from pyspark.sql.functions import arrow_udf
        from pyspark.sql.pandas.types import to_arrow_type

        refs = self._refs()
        with self.sql_conf(FILE_CONF):
            df = self._ref_df()

            file_type = to_arrow_type(FileType())

            def retag(a: pa.Array) -> pa.Array:
                # The mode tag of the returned struct must be the one of the declared type, and
                # the input here is a FILE EXTERNAL.
                return pa.StructArray.from_arrays(
                    a.flatten(), fields=list(file_type), mask=a.is_null()
                )

            @arrow_udf(FileType())
            def passthrough(a: pa.Array) -> pa.Array:
                # No FileRef wrapper: the argument is the struct of the FILE fields.
                assert pa.types.is_struct(a.type), a.type
                assert a.type.field("uri").metadata[b"file_mode"] == b"external"
                return retag(a)

            rows = df.select("id", passthrough("f").alias("p")).orderBy("id").collect()
            self.assertEqual([r.p for r in rows], refs)

            @arrow_udf("string")
            def uri(a: pa.Array) -> pa.Array:
                return a.field("uri")

            rows = df.select("id", uri("f").alias("u")).orderBy("id").collect()
            self.assertEqual([r.u for r in rows], [r.uri if r else None for r in refs])

            def make(n: int, **kwargs) -> pa.Array:
                return pa.StructArray.from_arrays(
                    [
                        pa.array(["s3://bucket/u"] * n, pa.string()),
                        pa.array([None] * n, pa.int64()),
                        pa.array([5] * n, pa.int64()),
                        pa.array([None] * n, pa.string()),
                        pa.array([None] * n, pa.string()),
                        pa.array([None] * n, pa.binary()),
                    ],
                    **kwargs,
                )

            @arrow_udf(FileType())
            def tagged(a: pa.Array) -> pa.Array:
                return make(len(a), fields=list(file_type))

            rows = self.spark.range(2).select(tagged("id").alias("u")).collect()
            self.assertEqual([r.u for r in rows], [FileRef("s3://bucket/u", None, 5)] * 2)

            # A struct array without the Arrow tags is not a FILE.
            @arrow_udf(FileType())
            def untagged(a: pa.Array) -> pa.Array:
                return make(len(a), names=list(FileType.FIELDS))

            with self.assertRaises(Exception) as ctx:
                self.spark.range(2).select(untagged("id")).collect()
            self.assertIn("ARROW_TYPE_MISMATCH", str(ctx.exception))

            def map_func(iterator):
                for batch in iterator:
                    assert pa.types.is_struct(batch.schema.field("f").type)
                    yield batch

            out = df.mapInArrow(map_func, df.schema)
            self.assertEqual([r.f for r in out.orderBy("id").collect()], refs)

    def _assert_file_type_unsupported(self, run):
        with self.assertRaises(Exception) as ctx:
            run()
        self.assertIn("UNSUPPORTED_FILE_TYPE", str(ctx.exception))

    def test_python_data_and_functions_reject_file_while_flag_off(self):
        from pyspark.sql.functions import udf, udtf

        ref = FileRef("s3://bucket/a.pdf")
        with self.sql_conf({"spark.sql.fileType.enabled": "false"}):
            self._assert_file_type_unsupported(
                lambda: self.spark.createDataFrame([(1, ref)], self._file_schema()).collect()
            )
            self._assert_file_type_unsupported(
                lambda: self.spark.createDataFrame([(1, None)], self._file_schema()).collect()
            )

            file_udf = udf(lambda _: ref, FileType())
            self._assert_file_type_unsupported(
                lambda: self.spark.range(1).select(file_udf("id")).collect()
            )

            @udtf(returnType=StructType([StructField("f", FileType())]))
            class FileUDTF:
                def eval(self):
                    yield (ref,)

            self._assert_file_type_unsupported(lambda: FileUDTF().collect())

    def test_python_data_source_rejects_file_while_flag_off(self):
        from pyspark.sql.datasource import DataSource, DataSourceReader

        class FileReader(DataSourceReader):
            def read(self, partition):
                yield (FileRef("s3://bucket/a.pdf"),)

        class FileDataSource(DataSource):
            @classmethod
            def name(cls):
                return "file_type_test_source"

            def schema(self):
                return StructType([StructField("f", FileType())])

            def reader(self, schema):
                return FileReader()

        self.spark.dataSource.register(FileDataSource)
        with self.sql_conf(FILE_CONF):
            rows = self.spark.read.format("file_type_test_source").load().collect()
            self.assertEqual([r.f for r in rows], [FileRef("s3://bucket/a.pdf")])
        with self.sql_conf({"spark.sql.fileType.enabled": "false"}):
            self._assert_file_type_unsupported(
                lambda: self.spark.read.format("file_type_test_source").load().collect()
            )

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_pandas_data_and_functions_reject_file_while_flag_off(self):
        import pandas as pd

        ref = FileRef("s3://bucket/a.pdf")
        pdf = pd.DataFrame({"id": [1], "f": [ref]})
        for arrow in ("true", "false"):
            with self.sql_conf(
                {
                    "spark.sql.fileType.enabled": "false",
                    "spark.sql.execution.arrow.pyspark.enabled": arrow,
                    "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
                }
            ):
                self._assert_file_type_unsupported(
                    lambda: self.spark.createDataFrame(pdf, self._file_schema()).collect()
                )
        with self.sql_conf({"spark.sql.fileType.enabled": "false"}):
            df = self.spark.range(1)

            def map_func(iterator):
                for _ in iterator:
                    yield pd.DataFrame({"f": [ref]})

            schema = StructType([StructField("f", FileType())])
            self._assert_file_type_unsupported(lambda: df.mapInPandas(map_func, schema).collect())

    def test_create_dataframe_infers_file_values_without_a_schema(self):
        ref = FileRef("s3://bucket/a.pdf", 0, 10, "text/plain", "e")
        with self.sql_conf(FILE_CONF):
            df = self.spark.createDataFrame([(1, ref), (2, None)], ["id", "f"])
            self.assertEqual(df.schema["f"].dataType, FileType())
            self.assertEqual([r.f for r in df.orderBy("id").collect()], [ref, None])
        with self.sql_conf({"spark.sql.fileType.enabled": "false"}):
            self._assert_file_type_unsupported(
                lambda: self.spark.createDataFrame([(1, ref)], ["id", "f"]).collect()
            )

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_create_dataframe_from_pandas_infers_file_values_with_and_without_arrow(self):
        import pandas as pd

        ref = FileRef("s3://bucket/a.pdf", 0, 10, "text/plain", "e")
        pdf = pd.DataFrame({"id": [1, 2], "f": [ref, None]})
        for arrow in ("true", "false"):
            with self.sql_conf(
                {
                    **FILE_CONF,
                    "spark.sql.execution.arrow.pyspark.enabled": arrow,
                    "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
                }
            ):
                df = self.spark.createDataFrame(pdf)
                self.assertEqual(df.schema["f"].dataType, FileType(), arrow)
                self.assertEqual([r.f for r in df.orderBy("id").collect()], [ref, None], arrow)

    def test_bare_file_ref_row_is_rejected(self):
        from pyspark.sql.functions import udtf

        ref = FileRef("s3://bucket/a.pdf")
        schema = StructType([StructField("f", FileType())])
        with self.sql_conf(FILE_CONF):
            with self.assertRaisesRegex(Exception, "Rows cannot be of type FileRef"):
                self.spark.createDataFrame([ref], schema).collect()

            @udtf(returnType=schema, useArrow=False)
            class BareFileRefUDTF:
                def eval(self):
                    yield ref

            with self.assertRaisesRegex(Exception, "Rows cannot be of type FileRef"):
                BareFileRefUDTF().collect()

    # FILE values in Python stateful processors.

    @contextmanager
    def _tws_file_conf(self):
        # transformWithState needs RocksDB state.
        with self.sql_conf(
            {
                **FILE_CONF,
                "spark.sql.streaming.stateStore.providerClass": (
                    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
                ),
            }
        ):
            yield

    def _tws_file_frame(self, directory):
        """Write one row per id with a FILE at the top level, in a struct, in an array and as a
        map value, all naming ``s3://bucket/<id>.bin``. Return the schema to read it with and
        the uri of each id. The FILE fields are written as a plain struct and read as FILE.

        Ids 3 and 4 have no uri: id 3 has null columns, and id 4 has a FILE at the top level but
        null FILE values in its struct, array and map."""
        fields = StructType(
            [
                StructField("uri", StringType()),
                StructField("offset", LongType()),
                StructField("size", LongType()),
                StructField("content_type", StringType()),
                StructField("checksum", StringType()),
                StructField("inline", BinaryType()),
            ]
        )

        def schema(file_type):
            return StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("f", file_type),
                    StructField("s", StructType([StructField("g", file_type)])),
                    StructField("a", ArrayType(file_type)),
                    StructField("m", MapType(StringType(), file_type)),
                ]
            )

        uris = {i: "s3://bucket/%d.bin" % i for i in (1, 2)}
        rows = []
        for i, uri in uris.items():
            value = (uri, None, i, "text/plain", None, None)
            rows.append((i, value, (value,), [value], {"k": value}))
        rows.append((3, None, None, None, None))
        file_4 = ("s3://bucket/4.bin", None, 4, None, None, None)
        rows.append((4, file_4, (None,), [None], {"k": None}))
        self.spark.createDataFrame(rows, schema(fields)).write.parquet(directory)
        return schema(FileType.external()), uris

    @staticmethod
    def _tws_kinds(value):
        """The shape of a value a Row processor got, with each FILE shown as its type."""
        kinds = FileTypeValueTestsMixin._tws_kinds
        if isinstance(value, FileRef):
            return "FileRef"
        if isinstance(value, dict):
            return "{%s}" % ",".join("%s:%s" % (k, kinds(v)) for k, v in value.items())
        if isinstance(value, tuple):
            return "(%s)" % ",".join(kinds(v) for v in value)
        if isinstance(value, list):
            return "[%s]" % ",".join(kinds(v) for v in value)
        return repr(value)

    @staticmethod
    def _tws_file_uris(value):
        """The uris of the FILE values in a value, in order, whatever its containers are."""
        if isinstance(value, FileRef):
            return [value.uri]
        if isinstance(value, dict):
            value = list(value.values())
        if isinstance(value, (tuple, list)):
            return [uri for v in value for uri in FileTypeValueTestsMixin._tws_file_uris(v)]
        return []

    # What a Row processor gets for the f, s, a and m columns of each id of _tws_file_frame.
    _TWS_RECEIVED = {
        1: "FileRef|{g:FileRef}|[FileRef]|[('k',FileRef)]",
        2: "FileRef|{g:FileRef}|[FileRef]|[('k',FileRef)]",
        3: "None|None|None|None",
        4: "FileRef|{g:None}|[None]|[('k',None)]",
    }

    def _tws_state_schema(self):
        return StructType(
            [
                StructField("f", FileType.external()),
                StructField("s", StructType([StructField("g", FileType.external())])),
                StructField("a", ArrayType(FileType.external())),
                StructField("m", MapType(StringType(), FileType.external())),
            ]
        )

    def _tws_pass_through_output(self):
        return StructType(
            [
                StructField("id", IntegerType()),
                StructField("received", StringType()),
                StructField("stored", StringType()),
                StructField("f", FileType.external()),
                StructField("s", StructType([StructField("g", FileType.external())])),
                StructField("a", ArrayType(FileType.external())),
            ]
        )

    def _run_tws(self, processor, output, name, initial_state=False):
        """Run the Row ``processor`` over _tws_file_frame and return the rows it output, ordered
        by id, and the uri of each id."""
        with tempfile.TemporaryDirectory() as directory, self._tws_file_conf():
            source = os.path.join(directory, "source")
            schema, uris = self._tws_file_frame(source)
            kwargs = {}
            if initial_state:
                kwargs["initialState"] = (
                    self.spark.read.schema(schema).parquet(source).groupBy("id")
                )
            query = (
                self.spark.readStream.schema(schema)
                .parquet(source)
                .groupBy("id")
                .transformWithState(processor, output, "Update", "None", **kwargs)
                .writeStream.format("memory")
                .queryName(name)
                .option("checkpointLocation", os.path.join(directory, "checkpoint"))
                .start()
            )
            try:
                query.processAllAvailable()
                return self.spark.table(name).orderBy("id").collect(), uris
            finally:
                query.stop()
                self.spark.catalog.dropTempView(name)

    def _check_tws_keep_files(self, processor, name, initial_state=False):
        """Run ``processor`` over _tws_file_frame, and check what it received, kept in state and
        returned as output."""
        rows, expected = self._run_tws(
            processor, self._tws_pass_through_output(), name, initial_state
        )
        expected[4] = "s3://bucket/4.bin"
        uris = {1: [expected[1]] * 4, 2: [expected[2]] * 4, 3: [], 4: [expected[4]]}
        self.assertEqual(
            [(row.id, row.received, row.stored) for row in rows],
            [(i, self._TWS_RECEIVED[i], ",".join(uris[i])) for i in (1, 2, 3, 4)],
        )
        # The FILE values the processor returned as it got them.
        self.assertEqual(
            [self._tws_file_uris([row.f, row.s, row.a]) for row in rows],
            [uris[1][:3], uris[2][:3], [], uris[4]],
        )
        self.assertEqual([row.s for row in rows][2:], [None, Row(g=None)])
        self.assertEqual([row.a for row in rows][2:], [None, [None]])

    @unittest.skipIf(
        not have_pyarrow or os.environ.get("PYTHON_GIL", "?") == "0",
        pyarrow_requirement_message or "Not supported in no-GIL mode",
    )
    def test_transform_with_state_keeps_input_file_values_in_value_state(self):
        # A Row processor gets each input FILE as a FileRef, wherever it is nested, can keep it in
        # a value state and read it back, and can return it.
        from pyspark.sql.streaming import StatefulProcessor

        state_schema = self._tws_state_schema()
        kinds, file_uris = self._tws_kinds, self._tws_file_uris

        class KeepFiles(StatefulProcessor):
            def init(self, handle):
                self.files = handle.getValueState("files", state_schema)

            def handleInputRows(self, key, rows, timerValues):
                for row in rows:
                    received = "|".join(kinds(v) for v in (row.f, row.s, row.a, row.m))
                    # A Row processor gets a map as a list of pairs, whatever its value type.
                    m = None if row.m is None else dict(row.m)
                    self.files.update((row.f, row.s, row.a, m))
                    stored = ",".join(file_uris(self.files.get()))
                    yield Row(
                        id=key[0], received=received, stored=stored, f=row.f, s=row.s, a=row.a
                    )

            def close(self):
                pass

        self._check_tws_keep_files(KeepFiles(), "file_tws_value_state")

    @unittest.skipIf(
        not have_pyarrow or os.environ.get("PYTHON_GIL", "?") == "0",
        pyarrow_requirement_message or "Not supported in no-GIL mode",
    )
    def test_transform_with_state_keeps_input_file_values_in_list_state(self):
        # FILE values in a list state, appended one by one and put as a list.
        from pyspark.sql.streaming import StatefulProcessor

        state_schema = self._tws_state_schema()
        kinds, file_uris = self._tws_kinds, self._tws_file_uris

        class KeepFileList(StatefulProcessor):
            def init(self, handle):
                self.files = handle.getListState("files", state_schema)

            def handleInputRows(self, key, rows, timerValues):
                for row in rows:
                    received = "|".join(kinds(v) for v in (row.f, row.s, row.a, row.m))
                    value = (row.f, row.s, row.a, None if row.m is None else dict(row.m))
                    self.files.appendValue(value)
                    self.files.appendList([value])
                    first, second = list(self.files.get())
                    self.files.put([first])
                    (kept,) = list(self.files.get())
                    assert file_uris(second) == file_uris(kept), (second, kept)
                    stored = ",".join(file_uris(kept))
                    yield Row(
                        id=key[0], received=received, stored=stored, f=row.f, s=row.s, a=row.a
                    )

            def close(self):
                pass

        self._check_tws_keep_files(KeepFileList(), "file_tws_list_state")

    @unittest.skipIf(
        not have_pyarrow or os.environ.get("PYTHON_GIL", "?") == "0",
        pyarrow_requirement_message or "Not supported in no-GIL mode",
    )
    def test_transform_with_state_keeps_input_file_values_in_map_state(self):
        # FILE values as the values of a map state, read back by key and by iteration.
        from pyspark.sql.streaming import StatefulProcessor

        state_schema = self._tws_state_schema()
        key_schema = StructType([StructField("name", StringType())])
        kinds, file_uris = self._tws_kinds, self._tws_file_uris

        class KeepFileMap(StatefulProcessor):
            def init(self, handle):
                self.files = handle.getMapState("files", key_schema, state_schema)

            def handleInputRows(self, key, rows, timerValues):
                for row in rows:
                    received = "|".join(kinds(v) for v in (row.f, row.s, row.a, row.m))
                    value = (row.f, row.s, row.a, None if row.m is None else dict(row.m))
                    self.files.updateValue(("x",), value)
                    by_key = self.files.getValue(("x",))
                    (entry,) = list(self.files.iterator())
                    assert file_uris(entry[1]) == file_uris(by_key), (entry, by_key)
                    (only_value,) = list(self.files.values())
                    assert file_uris(only_value) == file_uris(by_key), (only_value, by_key)
                    stored = ",".join(file_uris(by_key))
                    yield Row(
                        id=key[0], received=received, stored=stored, f=row.f, s=row.s, a=row.a
                    )

            def close(self):
                pass

        self._check_tws_keep_files(KeepFileMap(), "file_tws_map_state")

    @unittest.skipIf(
        not have_pyarrow or os.environ.get("PYTHON_GIL", "?") == "0",
        pyarrow_requirement_message or "Not supported in no-GIL mode",
    )
    def test_transform_with_state_initial_state_file_values_are_file_refs(self):
        # With an initial state, the Row processor gets the FILE values of both the initial state
        # and the input as FileRefs, and can return them.
        from pyspark.sql.streaming import StatefulProcessor

        state_schema = StructType([StructField("f", FileType.external())])

        class KeepInitialFile(StatefulProcessor):
            def init(self, handle):
                self.file = handle.getValueState("file", state_schema)

            def handleInitialState(self, key, initialState, timerValues):
                self.file.update((initialState.f,))

            def handleInputRows(self, key, rows, timerValues):
                for row in rows:
                    (initial,) = self.file.get()
                    g = None if row.s is None else row.s["g"]
                    kinds = ",".join(type(v).__name__ for v in (initial, row.f, g))
                    yield Row(id=key[0], kinds=kinds, f=initial)

            def close(self):
                pass

        output = StructType(
            [
                StructField("id", IntegerType()),
                StructField("kinds", StringType()),
                StructField("f", FileType.external()),
            ]
        )
        rows, expected = self._run_tws(
            KeepInitialFile(), output, "file_tws_initial_state", initial_state=True
        )
        expected[4] = "s3://bucket/4.bin"
        self.assertEqual(
            [(row.id, row.kinds, None if row.f is None else row.f.uri) for row in rows],
            [
                (1, "FileRef,FileRef,FileRef", expected[1]),
                (2, "FileRef,FileRef,FileRef", expected[2]),
                (3, "NoneType,NoneType,NoneType", None),
                (4, "FileRef,FileRef,NoneType", expected[4]),
            ],
        )

    @unittest.skipIf(
        not have_pyarrow or os.environ.get("PYTHON_GIL", "?") == "0",
        pyarrow_requirement_message or "Not supported in no-GIL mode",
    )
    def test_transform_with_state_rejects_file_map_state_key(self):
        # A FILE has no ordering, so it cannot be the key of a map state, as it cannot be a
        # grouping key, at the top of a key field or nested in it.
        from pyspark.sql.streaming import StatefulProcessor

        file = FileType.external()
        key_schemas = {
            "top level": StructType([StructField("k", file)]),
            "struct": StructType([StructField("k", StructType([StructField("f", file)]))]),
            "array": StructType([StructField("k", ArrayType(file))]),
            "map value": StructType([StructField("k", MapType(StringType(), file))]),
        }
        value_schema = StructType([StructField("v", IntegerType())])

        def file_keyed_map(key_schema):
            class FileKeyedMap(StatefulProcessor):
                def init(self, handle):
                    self.files = handle.getMapState("files", key_schema, value_schema)

                def handleInputRows(self, key, rows, timerValues):
                    for row in rows:
                        self.files.updateValue((row.f,), (1,))
                        yield Row(id=key[0], kinds="", f=None)

                def close(self):
                    pass

            return FileKeyedMap()

        output = StructType(
            [
                StructField("id", IntegerType()),
                StructField("kinds", StringType()),
                StructField("f", FileType.external()),
            ]
        )
        for kind, key_schema in key_schemas.items():
            with self.subTest(key=kind):
                with self.assertRaises(Exception) as ctx:
                    self._run_tws(file_keyed_map(key_schema), output, "file_tws_map_key")
                self.assertIn("GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE", str(ctx.exception))

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_stateful_processors_reject_file_grouping_key(self):
        # A FILE has no defined equality, so a Python stateful processor cannot group by it, also
        # when it is nested in a struct.
        from pyspark.sql.streaming import StatefulProcessor
        from pyspark.sql.streaming.state import GroupStateTimeout

        class Echo(StatefulProcessor):
            def init(self, handle):
                pass

            def handleInputRows(self, key, rows, timerValues):
                yield from rows

            def close(self):
                pass

        output = StructType([StructField("id", IntegerType())])
        state = StructType([StructField("n", IntegerType())])
        with tempfile.TemporaryDirectory() as directory, self._tws_file_conf():
            source = os.path.join(directory, "source")
            schema, _ = self._tws_file_frame(source)
            stream = self.spark.readStream.schema(schema).parquet(source)
            # Classic PySpark analyzes each DataFrame as it is built, Spark Connect when its
            # schema is asked for, so both happen inside assertRaises.
            builders = {
                "transformWithState": lambda g: g.transformWithState(
                    Echo(), output, "Update", "None"
                ),
                "transformWithStateInPandas": lambda g: g.transformWithStateInPandas(
                    Echo(), output, "Update", "None"
                ),
                "applyInPandasWithState": lambda g: g.applyInPandasWithState(
                    lambda k, pdfs, st: iter([]),
                    output,
                    state,
                    "Update",
                    GroupStateTimeout.NoTimeout,
                ),
            }
            for key in ("f", "s"):
                for name, build in builders.items():
                    with self.assertRaises(Exception, msg=(key, name)) as ctx:
                        build(stream.groupBy(key)).schema
                    self.assertIn(
                        "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE", str(ctx.exception), (key, name)
                    )

    @unittest.skipIf(
        not have_pandas or not have_pyarrow or os.environ.get("PYTHON_GIL", "?") == "0",
        pandas_requirement_message or pyarrow_requirement_message or "Not supported in no-GIL mode",
    )
    def test_transform_with_state_in_pandas_keeps_file_values_in_state(self):
        # A pandas processor keeps the FILE values of its input in a value state and reads them
        # back as FileRefs.
        import pandas as pd

        from pyspark.sql.streaming import StatefulProcessor

        state_schema = self._tws_state_schema()
        file_uris = self._tws_file_uris

        class KeepFiles(StatefulProcessor):
            def init(self, handle):
                self.files = handle.getValueState("files", state_schema)

            def handleInputRows(self, key, rows, timerValues):
                for pdf in rows:
                    for f, s, a, m in zip(pdf["f"], pdf["s"], pdf["a"], pdf["m"]):
                        # pandas gives an array as a NumPy array, which list(a) turns into a list
                        # for the state, and a map as a dict, which dict(m) only copies.
                        a = None if a is None else list(a)
                        m = None if m is None else dict(m)
                        self.files.update((f, s, a, m))
                        stored = self.files.get()
                        kinds = ",".join(
                            type(v).__name__
                            for v in (stored[0], None if stored[1] is None else stored[1]["g"])
                        )
                        yield pd.DataFrame(
                            {
                                "id": [key[0]],
                                "kinds": [kinds],
                                "stored": [",".join(file_uris(stored))],
                            }
                        )

            def close(self):
                pass

        output = StructType(
            [
                StructField("id", IntegerType()),
                StructField("kinds", StringType()),
                StructField("stored", StringType()),
            ]
        )
        with tempfile.TemporaryDirectory() as directory, self._tws_file_conf():
            source = os.path.join(directory, "source")
            schema, expected = self._tws_file_frame(source)
            query = (
                self.spark.readStream.schema(schema)
                .parquet(source)
                .groupBy("id")
                .transformWithStateInPandas(KeepFiles(), output, "Update", "None")
                .writeStream.format("memory")
                .queryName("file_twsp_state")
                .option("checkpointLocation", os.path.join(directory, "checkpoint"))
                .start()
            )
            try:
                query.processAllAvailable()
                rows = self.spark.table("file_twsp_state").orderBy("id").collect()
            finally:
                query.stop()
                self.spark.catalog.dropTempView("file_twsp_state")
        self.assertEqual(
            [(row.id, row.kinds, row.stored) for row in rows],
            [
                (1, "FileRef,FileRef", ",".join([expected[1]] * 4)),
                (2, "FileRef,FileRef", ",".join([expected[2]] * 4)),
                (3, "NoneType,NoneType", ""),
                (4, "FileRef,NoneType", "s3://bucket/4.bin"),
            ],
        )

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_apply_in_pandas_with_state_keeps_file_values_in_state(self):
        # applyInPandasWithState keeps a FILE in its state across micro-batches and reads it
        # back as a FileRef.
        import pandas as pd

        from pyspark.sql.streaming.state import GroupStateTimeout

        def func(key, pdfs, state):
            previous = state.get[0] if state.exists else None
            last = previous
            for pdf in pdfs:
                for f in pdf["f"]:
                    last = f
            state.update((last,))
            (stored,) = state.get
            yield pd.DataFrame(
                {
                    "id": [key[0]],
                    "previous": [type(previous).__name__],
                    "stored": [type(stored).__name__],
                    "uri": [None if stored is None else stored.uri],
                }
            )

        state_schema = StructType([StructField("f", FileType.external())])
        output = StructType(
            [
                StructField("id", IntegerType()),
                StructField("previous", StringType()),
                StructField("stored", StringType()),
                StructField("uri", StringType()),
            ]
        )
        with tempfile.TemporaryDirectory() as directory, self._tws_file_conf():
            source = os.path.join(directory, "source")
            schema, expected = self._tws_file_frame(source)
            # A second file of the same ids, so that each key reads the state it kept.
            self._tws_file_frame(os.path.join(directory, "source2"))
            os.replace(
                os.path.join(directory, "source2"),
                os.path.join(source, "second"),
            )
            query = (
                self.spark.readStream.schema(schema)
                .option("maxFilesPerTrigger", 1)
                .option("recursiveFileLookup", "true")
                .parquet(source)
                .groupBy("id")
                .applyInPandasWithState(
                    func, output, state_schema, "Update", GroupStateTimeout.NoTimeout
                )
                .writeStream.format("memory")
                .outputMode("update")
                .queryName("file_aipws_state")
                .option("checkpointLocation", os.path.join(directory, "checkpoint"))
                .start()
            )
            try:
                query.processAllAvailable()
                rows = self.spark.table("file_aipws_state").collect()
            finally:
                query.stop()
                self.spark.catalog.dropTempView("file_aipws_state")
        # Every key that kept a FILE reads it back from the state as a FileRef in the later
        # micro-batch (`previous`), and keeps a FileRef again (`stored`).
        later = {
            row.id: (row.previous, row.stored, row.uri)
            for row in rows
            if row.previous != "NoneType"
        }
        self.assertEqual(
            later,
            {
                1: ("FileRef", "FileRef", expected[1]),
                2: ("FileRef", "FileRef", expected[2]),
                4: ("FileRef", "FileRef", "s3://bucket/4.bin"),
            },
        )


class FileTypeTests(FileTypeValueTestsMixin, ReusedSQLTestCase):
    def test_python_function_file_check_uses_the_analyzing_session(self):
        # The FILE check on the declared type of a Python function runs when the query is
        # analyzed, under the session that owns it, not when the function call is built.
        from pyspark.sql.functions import udf

        ref = FileRef("s3://bucket/a.pdf")
        file_udf = udf(lambda _: ref, FileType())
        other = self.spark.newSession()
        other.conf.set("spark.sql.fileType.enabled", "false")
        with self.sql_conf(FILE_CONF):
            column = file_udf("id")
            self.assertEqual(self.spark.range(1).select(column).first()[0], ref)
            with self.assertRaises(Exception) as ctx:
                other.range(1).select(column).collect()
            self.assertIn("UNSUPPORTED_FILE_TYPE", str(ctx.exception))

    def test_bare_file_ref_with_file_schema_is_wrapped(self):
        # With a FILE type rather than a struct as the schema, classic createDataFrame wraps each
        # value into a one-field row, so a bare FileRef is a value here, not a row.
        ref = FileRef("s3://bucket/a.pdf")
        with self.sql_conf(FILE_CONF):
            rows = self.spark.createDataFrame([ref], FileType()).collect()
            self.assertEqual([r[0] for r in rows], [ref])

    def test_create_dataframe_rejects_mistyped_offset_and_size(self):
        # The pickle path would store a float size as NULL; the verifier rejects it instead.
        with self.sql_conf(FILE_CONF):
            for kwargs in ({"offset": 1.0}, {"size": 1024.0}, {"size": "1024"}, {"size": True}):
                ref = FileRef("s3://bucket/a.pdf")
                for k, v in kwargs.items():
                    setattr(ref, k, v)
                with self.assertRaises(PySparkTypeError, msg=str(kwargs)):
                    self.spark.createDataFrame([(1, ref)], self._file_schema())

    def test_empty_file_ref_is_rejected(self):
        # A FILE value needs a uri or inline bytes. The pickle path (rows passed to classic
        # createDataFrame) checks it; the Arrow paths do not yet.
        with self.sql_conf(FILE_CONF):
            with self.assertRaises(Exception) as ctx:
                self.spark.createDataFrame([(1, FileRef(None))], self._file_schema()).collect()
            self.assertIn("MALFORMED_FILE_REF.EMPTY_VALUE", str(ctx.exception))


if __name__ == "__main__":
    from pyspark.testing import main

    main()
