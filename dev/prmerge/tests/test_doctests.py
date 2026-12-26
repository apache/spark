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

"""
Runs the doctests of the `prmerge` modules as part of the unit test suite.

The doctests of `dev/merge_spark_pr.py` itself run from its `__main__` block, but
`doctest.testmod()` skips objects that the script imports, so the doctests of the modules in
`prmerge/` would never run there.
"""

import doctest
import pkgutil

import prmerge


def load_tests(loader, tests, ignore):
    for info in pkgutil.iter_modules(prmerge.__path__):
        if info.name != "tests":
            tests.addTests(doctest.DocTestSuite(f"prmerge.{info.name}"))
    return tests
