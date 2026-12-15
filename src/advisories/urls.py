from django.urls import path

from advisories import views

urlpatterns = [
    path(
        "advisories/<str:osv_id>/",
        views.advisory_detail,
        name="lookup-advisory",
    ),
    path(
        "packages/pypi/<str:name>/<str:version>/",
        views.package_advisories,
        name="lookup-package",
    ),
]
