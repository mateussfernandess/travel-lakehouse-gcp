from pathlib import Path

import pytest

from travel_lakehouse.dataform_local import Project, connect, register_landing, run_project
from travel_lakehouse.generator import generate_batch, write_batch

ROOT = Path(__file__).resolve().parents[1]
DATAFORM_DIR = ROOT / "dataform"


@pytest.fixture(scope="session")
def project() -> Project:
    return Project.load(DATAFORM_DIR)


@pytest.fixture(scope="session")
def landing(tmp_path_factory) -> Path:
    path = tmp_path_factory.mktemp("landing")
    write_batch(generate_batch(1, n_trips=200), path)
    return path


@pytest.fixture(scope="session")
def lakehouse(project, landing):
    """Pipeline completo (full refresh) sobre o lote 1."""
    con = connect()
    register_landing(con, landing)
    result = run_project(con, project, full_refresh=True)
    yield con, result
    con.close()
