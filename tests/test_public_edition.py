import io
import wave
from harvester.worker import metadata
from harvester.library import default_library

def test_public_wav_duration():
    data = io.BytesIO()
    with wave.open(data, 'wb') as audio:
        audio.setnchannels(1)
        audio.setsampwidth(2)
        audio.setframerate(8000)
        audio.writeframes(b'\x00\x00' * 8000)
    assert metadata(data.getvalue(), 'audio')['duration'] == 1

def test_separate_export_path():
    assert default_library().name == 'DaharHarvesterOSSExports'


def test_folder_probe_does_not_overwrite_existing_file(tmp_path):
    from harvester.app import validated_folder
    existing = tmp_path / '.dahar-write-check'
    existing.write_bytes(b'preserve this file')
    assert validated_folder(str(tmp_path)) == str(tmp_path)
    assert existing.read_bytes() == b'preserve this file'
    assert list(tmp_path.iterdir()) == [existing]
