"""Import the GNIP bundle with Superset's assets importer, which OVERWRITES existing objects
(database, datasets incl. their metrics/columns, charts, dashboard) instead of skipping them.
`superset import-dashboards` only overwrites the dashboard itself, so changed charts or metrics in
build_bundle.py would never reach an existing installation.

    python import_assets.py BUNDLE.zip ADMIN_USERNAME      (run by bootstrap.sh)
"""
import sys
from zipfile import ZipFile

from superset.app import create_app

app = create_app()
with app.app_context():
    from superset import security_manager
    from superset.commands.importers.v1.assets import ImportAssetsCommand
    from superset.commands.importers.v1.utils import get_contents_from_bundle
    from superset.utils.core import override_user

    path, username = sys.argv[1], sys.argv[2]
    with ZipFile(path) as bundle:
        contents = get_contents_from_bundle(bundle)
    with override_user(security_manager.find_user(username=username)):
        ImportAssetsCommand(contents).run()
    print(f"imported {len(contents)} files from {path} (overwrite)")
