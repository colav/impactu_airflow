"""Delivery package of a Kahi release: dehydrated copy, quality metrics and archives.

Used by the ``load_kahi_delivery_dev`` DAG. The modules import pymongo objects only
through their arguments, so they load without Airflow.
"""
