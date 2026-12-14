# **************************************************************************
# *
# * Authors:     Grigory Sharov (gsharov@mrclmb.ac.uk) [1]
# *
# * [1] MRC Laboratory of Molecular Biology (MRC-LMB)
# *
# * This program is free software; you can redistribute it and/or modify
# * it under the terms of the GNU General Public License as published by
# * the Free Software Foundation; either version 3 of the License, or
# * (at your option) any later version.
# *
# * This program is distributed in the hope that it will be useful,
# * but WITHOUT ANY WARRANTY; without even the implied warranty of
# * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# * GNU General Public License for more details.
# *
# * You should have received a copy of the GNU General Public License
# * along with this program; if not, write to the Free Software
# * Foundation, Inc., 59 Temple Place, Suite 330, Boston, MA
# * 02111-1307  USA
# *
# *  All comments concerning this program package may be sent to the
# *  e-mail address 'gsharov@mrclmb.ac.uk'
# *
# **************************************************************************

import os
import unittest
from datetime import datetime as dt, timezone as tz

from em_health.utils.import_xml import ImportXML
from em_health.utils.tools import run_command
from em_health.db_manager import DatabaseManager
from em_health import db_stats


TEST_SERIAL = 9999
XML_FN = os.path.join(os.path.dirname(__file__), '%d_data.xml.gz' % TEST_SERIAL)
XML_FN2 = os.path.join(os.path.dirname(__file__), '%d_changed_data.xml.gz' % TEST_SERIAL)
JSON_INFO = [{
    "instrument": "%d, Test Instrument" % TEST_SERIAL,
    "serial": TEST_SERIAL,
    "model": "Test instrument",
    "name": "Test",
    "type": "tem",
    "template": "krios",
    "server": "127.0.0.1"
}]
MANAGER = os.getenv("MANAGER_TYPE", "podman")


def pg_prove(dbname: str, tests: str) -> None:
    """Run pgTAP tests inside the DB container.
    :param dbname: database to test
    :param tests: test file path inside the container, may contain a glob pattern.
                  It is passed to the container shell as $2 and expanded there.
    """
    run_command([MANAGER, "exec", "emhealth-db", "sh", "-c",
                 'pg_prove -d "$1" -U postgres $2', "sh", dbname, tests])


class TestEMHealth(unittest.TestCase):

    @staticmethod
    def delete_test_instrument():
        with DatabaseManager("tem") as dbm:
            dbm.run_query("""
                SELECT events.delete_instrument(id)
                FROM events.instruments
                WHERE serial = %s;
                """, values=(TEST_SERIAL,))

    def check_enumerations(self, enums: dict[str, dict]):
        self.assertEqual(len(enums), 41)
        self.assertEqual(enums["MicroscopeType"]["Tecnai"], 2)
        self.assertEqual(enums["VacuumState_enum"]["AllVacuumColumnValvesClosed"], 6)
        self.assertEqual(len(enums["FegState_enum"]), 8)

    def check_parameters(self, params: dict[int, dict]):
        self.assertEqual(len(params), 391)
        self.assertIn(171, params)
        self.assertEqual(params[184]["param_name"], "Laldwr")
        self.assertEqual(params[231]["display_name"], "Emission Current")
        self.assertEqual(params[400]["enum_name"], "CameraInsertStatus_enum")

    def check_datapoints(self, points: list[tuple]):
        expected = {
            (dt(2025,7,28,10,48,42,685000, tzinfo=tz.utc), 347): 5.602248,
            (dt(2025,7,28,11,24,2,283000,tzinfo=tz.utc), 93): 2
        }

        match_count = 0
        for p in points:
            key = (p[0], p[2])
            if key in expected:
                self.assertEqual(p[3], expected[key])
                match_count += 1

        self.assertEqual(match_count, 2)

    def test_client(self):
        """ Test import with and without modified data. """
        self.delete_test_instrument()
        self.addCleanup(self.delete_test_instrument)

        # first import
        with ImportXML(XML_FN, JSON_INFO) as parser:
            parser.parse_enumerations()
            self.check_enumerations(parser.enum_values)
            parser.parse_parameters()
            self.check_parameters(parser.params)
            instr_dict = parser.get_microscope_dict()
            config_dict = {"params": parser.params, "enums": parser.enum_values}

            with DatabaseManager(parser.db_name) as dbm:
                instrument_id = dbm.add_instrument(instr_dict, config_dict)
                # convert to list since we need to iterate twice
                datapoints = list(parser.parse_values(instrument_id, parser.params))
                self.check_datapoints(datapoints)
                dbm.write_data(datapoints)
                if parser.thresholds:
                    dbm.add_thresholds(instrument_id, parser.thresholds)

        pg_prove("tem", "/sql/tests/pgtap/04_import.sql")

        # second import
        with ImportXML(XML_FN2, JSON_INFO) as parser2:
            parser2.parse_enumerations()
            parser2.parse_parameters()
            instr_dict = parser2.get_microscope_dict()
            config_dict = {"params": parser2.params, "enums": parser2.enum_values}

            with DatabaseManager(parser2.db_name) as dbm:
                _ = dbm.add_instrument(instr_dict, config_dict)
                dbm.write_data(datapoints)

            pg_prove("tem", "/sql/tests/pgtap/05_import2.sql")

    def test_stats_registry(self):
        """ Test views/mviews/caggs. """
        sql_dir = DatabaseManager.get_path("events")
        files = {f"events.{f.stem}" for folder in ['caggs', 'views', 'mviews'] for f in (sql_dir / folder).glob("*.sql")}
        names = {s.name for s in db_stats.STATS}
        self.assertEqual(files, names)

        for s in db_stats.STATS:
            with self.subTest(view=s.name):
                self.assertTrue(DatabaseManager.get_path(s.path).exists())
                self.assertEqual(s.policy is not None, s.kind == "cagg")
                for db in s.dbs:
                    self.assertLessEqual(set(s.deps), set(db_stats.registry(db)))

        sem = db_stats.registry("sem")
        self.assertEqual(db_stats.downstream(sem, ["events.em_off"]), {"events.em_off", "events.sem_ready_states",
                                                                      "events.sem_beamtime_daily",
                                                                      "events.sem_ppal_base_daily",
                                                                      "events.sem_chamber_base_daily"})
        self.assertEqual(db_stats.ordered(sem, db_stats.upstream(sem, ["events.sem_pressure_monthly"])),
                         ["events.sem_pressure_hourly", "events.sem_pressure_daily", "events.sem_pressure_monthly"])

    def test_pgtap_tem(self):
        """ pgTAP tests for TEM. """
        pg_prove("tem", "/sql/tests/pgtap/0[1-3]*.sql")

    def test_pgtap_sem(self):
        """ pgTAP tests for SEM. """
        pg_prove("sem", "/sql/tests/pgtap/0[1-3]*.sql")


if __name__ == '__main__':
    unittest.main()
