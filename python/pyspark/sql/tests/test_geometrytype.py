# -*- encoding: utf-8 -*-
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

from pyspark.sql.types import GeographyType, GeometryType
from pyspark.sql.utils import IllegalArgumentException
from pyspark.testing.sqlutils import ReusedSQLTestCase


class GeometryTypeTestMixin:
    # Test cases for GeometryType construction based on SRID.

    def test_geometrytype_specified_valid_srid(self):
        """Test that GeometryType is constructed correctly when a valid SRID is specified."""

        supported_srid = {
            0: "SRID:0",
            3857: "EPSG:3857",
            4326: "OGC:CRS84",
            # The OGC standardizations are the canonical string IDs of their EPSG codes.
            4267: "OGC:CRS27",
            4269: "OGC:CRS83",
            # Any projected or geographic CRS in the PROJ registry PySpark ships, EPSG or ESRI.
            2154: "EPSG:2154",
            32610: "EPSG:32610",
            4612: "EPSG:4612",
            102100: "ESRI:102100",
        }

        for srid, crs in supported_srid.items():
            geometry_type = GeometryType(srid)
            self.assertEqual(geometry_type.srid, srid)
            self.assertEqual(geometry_type.typeName(), "geometry")
            self.assertEqual(geometry_type.simpleString(), f"geometry({srid})")
            self.assertEqual(geometry_type.jsonValue(), f"geometry({crs})")
            self.assertEqual(repr(geometry_type), f"GeometryType({srid})")

    def test_geometrytype_specified_invalid_srid(self):
        """Test that the correct error is returned when an invalid SRID value is specified."""

        for srid in [-4612, -4326, -2, -1, 1, 2, 9999, 999999]:
            with self.assertRaises(IllegalArgumentException) as error_context:
                GeometryType(srid)
            srid_header = "[ST_INVALID_SRID_VALUE] Invalid or unsupported SRID"
            self.assertEqual(
                str(error_context.exception),
                f"{srid_header} (spatial reference identifier) value: {srid}.",
            )

    # Special string value "ANY" in place of SRID is used to denote a mixed GEOMETRY type.

    def test_geometrytype_any_specifier(self):
        """Test that GeometryType is constructed correctly with ANY specifier for mixed SRID."""

        geometry_type = GeometryType("ANY")
        self.assertEqual(geometry_type.srid, GeometryType.MIXED_SRID)
        self.assertEqual(geometry_type.typeName(), "geometry")
        self.assertEqual(geometry_type.simpleString(), "geometry(any)")
        self.assertEqual(repr(geometry_type), "GeometryType(ANY)")

    # The tests below verify GEOMETRY type object equality based on SRID values.

    def test_geometrytype_same_srid_values(self):
        """Test that two GeometryTypes with the same SRID are equal, however they were built."""

        for srid in [0, 3857, 4326, 2154]:
            geometry_type_1 = GeometryType(srid)
            geometry_type_2 = GeometryType(srid)
            self.assertEqual(geometry_type_1.srid, geometry_type_2.srid)
            self.assertEqual(geometry_type_1, geometry_type_2)
            self.assertEqual(hash(geometry_type_1), hash(geometry_type_2))

        # Equality depends on the SRID only, as on the JVM side: a type parsed from any CRS string
        # equals the type constructed from the SRID it resolves to, whatever the CRS spelling.
        supported_crs = {"EPSG:4326": 4326, "OGC:CRS84": 4326, "EPSG:4269": 4269, "SRID:0": 0}
        for crs, srid in supported_crs.items():
            geometry_type_from_crs = GeometryType._from_crs(crs)
            self.assertEqual(geometry_type_from_crs, GeometryType(srid))
            self.assertEqual(GeometryType(srid), geometry_type_from_crs)
            self.assertEqual(hash(geometry_type_from_crs), hash(GeometryType(srid)))
        self.assertEqual(GeometryType._from_crs("EPSG:4326"), GeometryType._from_crs("OGC:CRS84"))
        self.assertEqual(GeometryType("ANY"), GeometryType._from_crs("srid:any"))
        self.assertEqual(len({GeometryType(4326), GeometryType._from_crs("EPSG:4326")}), 1)

    def test_geometrytype_different_srid_values(self):
        """Test that two GeometryTypes with different SRIDs are not equal."""

        for srid in [0, 4326]:
            geometry_type_1 = GeometryType(srid)
            geometry_type_2 = GeometryType("ANY")
            self.assertNotEqual(geometry_type_1.srid, geometry_type_2.srid)
            self.assertNotEqual(geometry_type_1, geometry_type_2)
            geometry_type_3 = GeometryType(3857)
            self.assertNotEqual(geometry_type_1.srid, geometry_type_3.srid)
            self.assertNotEqual(geometry_type_1, geometry_type_3)

        # A geometry and a geography with the same SRID are different types.
        self.assertNotEqual(GeometryType(4326), GeographyType(4326))
        self.assertNotEqual(GeometryType("ANY"), GeographyType("ANY"))

    # The tests below verify GEOMETRY type JSON parsing based on the CRS value.

    def test_geometrytype_from_invalid_crs(self):
        """Test that GeometryType construction fails when an invalid CRS is specified."""

        for invalid_crs in [
            "srid",
            "any",
            "ogccrs84",
            "ogc:crs84",
            "ogc:CRS84",
            "asdf",
            "",
            "EPSG:999999",
            "INVALID:ID",
        ]:
            with self.assertRaises(IllegalArgumentException) as error_context:
                GeometryType._from_crs(invalid_crs)
            crs_header = "[ST_INVALID_CRS_VALUE] Invalid or unsupported CRS"
            self.assertEqual(
                str(error_context.exception),
                f"{crs_header} (coordinate reference system) value: '{invalid_crs}'.",
            )

    def test_geometrytype_from_valid_crs(self):
        """Test that GeometryType construction passes when a valid CRS is specified."""

        supported_crs = {
            "SRID:0": 0,
            "EPSG:3857": 3857,
            "OGC:CRS84": 4326,
            # The EPSG spelling of an OGC-standardized CRS resolves to the same SRID.
            "EPSG:4326": 4326,
            "OGC:CRS83": 4269,
            "EPSG:2154": 2154,
            "EPSG:32610": 32610,
            "ESRI:102100": 102100,
        }
        for valid_crs, srid in supported_crs.items():
            geometry_type = GeometryType._from_crs(valid_crs)
            self.assertEqual(geometry_type.srid, srid)
            self.assertEqual(geometry_type.typeName(), "geometry")
            self.assertEqual(geometry_type.simpleString(), f"geometry({srid})")
            self.assertEqual(geometry_type.jsonValue(), f"geometry({valid_crs})")
            self.assertEqual(repr(geometry_type), f"GeometryType({srid})")


class GeometryTypeTest(GeometryTypeTestMixin, ReusedSQLTestCase):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
