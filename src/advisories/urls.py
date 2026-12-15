from django.urls import path

from advisories import views

urlpatterns = [
    path(
        "advisories/<str:osv_id>/",
        views.advisory_detail,
        name="advisory-detail",
    ),
    path(
        "packages/pypi/<str:name>/<str:version>/advisories/",
        views.package_advisories,
        name="package-advisories",
    ),
]
