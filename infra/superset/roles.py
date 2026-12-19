"""Superset roles of the cahier des charges (§9.3), run inside the superset container:

  Get-Content infra/superset/roles.py | docker compose exec -T -e ANALYST_PW=... -e OPERATOR_PW=... superset python -
  (scripts/superset_roles.ps1 does it with the passwords of .env)

  Analyste  : Gamma (read dashboards) + access to the AGGREGATED datasets only (congestion_*,
              pred_quality_*): no per-vessel row, no SQL Lab.
  Operateur : Gamma + sql_lab + every dataset of the "Lakehouse (Thrift)" database
              (per-vessel tables, still pseudonymised: the id map stays in PostgreSQL).
Users "analyste" and "operateur" get these roles (created once; password updated on each run).
Idempotent.
"""
import os

from superset.app import create_app

app = create_app()
with app.app_context():
    from superset import db, security_manager as sm
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.core import Database

    gamma, sql_lab = sm.find_role("Gamma"), sm.find_role("sql_lab")
    lake = db.session.query(Database).filter_by(database_name="Lakehouse (Thrift)").one()
    tables = db.session.query(SqlaTable).filter_by(database_id=lake.id).all()
    aggregated = [t for t in tables if t.table_name.startswith(("congestion_", "pred_quality_"))]

    def pv(permission, view):
        p = sm.find_permission_view_menu(permission, view)
        if p is None:
            sm.add_permission_view_menu(permission, view)
            p = sm.find_permission_view_menu(permission, view)
        return p

    def set_role(name, perms):
        role = sm.find_role(name) or sm.add_role(name)
        role.permissions = list({p.id: p for p in perms if p is not None}.values())
        db.session.commit()
        print(f"role {name}: {len(role.permissions)} permissions")
        return role

    analyst = set_role("Analyste", list(gamma.permissions)
                       + [pv("datasource_access", t.perm) for t in aggregated])
    operator = set_role("Operateur", list(gamma.permissions) + list(sql_lab.permissions)
                        + [pv("database_access", lake.perm)]
                        + [pv("datasource_access", t.perm) for t in tables])

    for username, role, env in (("analyste", analyst, "ANALYST_PW"), ("operateur", operator, "OPERATOR_PW")):
        password = os.environ.get(env)
        if not password:
            raise SystemExit(f"{env} is empty")
        user = sm.find_user(username=username)
        if user is None:
            sm.add_user(username, username.capitalize(), "SanPedro", f"{username}@sanpedro.local", role,
                        password=password)
        else:
            user.roles = [role]
            sm.reset_password(user.id, password)
            db.session.commit()
        print(f"user {username}: role {role.name}")
    print("analyst datasets:", ", ".join(t.table_name for t in aggregated) or "none yet (run superset_setup.py)")
