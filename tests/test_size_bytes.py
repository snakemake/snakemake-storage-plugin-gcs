from unittest.mock import Mock

import pytest

from snakemake_storage_plugin_gcs import StorageObject


@pytest.mark.parametrize("byte_count", [0, 511, 1024, 1025])
def test_size_preserves_blob_byte_count(byte_count):
    obj = Mock(key="data/file.csv")
    obj.is_directory.return_value = False
    obj.bucket.get_blob.return_value.size = byte_count

    assert StorageObject.size(obj) == byte_count
    obj.bucket.get_blob.assert_called_once_with("data/file.csv")


def test_directory_size_is_zero_without_blob_lookup():
    obj = Mock()
    obj.is_directory.return_value = True

    assert StorageObject.size(obj) == 0
    obj.bucket.get_blob.assert_not_called()
