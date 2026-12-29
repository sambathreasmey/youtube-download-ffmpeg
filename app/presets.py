"""Output presets shared by the web app (listing) and the worker (processing).

Each preset re-encodes to H.264 + AAC MP4 at the exact size a platform expects.
`fit` is always "blur": the video is scaled to fit and the empty space is filled
with a blurred copy of the picture (no black bars). `size=None` keeps the source size.
"""

PRESETS = {
    "best": {
        "label": "Best quality",
        "badge": "Max",
        "desc": "Highest resolution up to 4K. Re-encoded to H.264 only if needed (visually lossless).",
        "src_height": 2160, "size": None, "fps": None,
        "crf": 18, "x264_preset": "medium", "abr": "256k",
    },
    "youtube": {
        "label": "YouTube / Landscape 1080p",
        "badge": "16:9 · 1920×1080",
        "desc": "Standard widescreen for YouTube, Facebook, LinkedIn.",
        "src_height": 1080, "size": (1920, 1080), "fps": None,
        "crf": 18, "x264_preset": "medium", "abr": "192k",
    },
    "vertical": {
        "label": "TikTok · Reels · Shorts",
        "badge": "9:16 · 1080×1920",
        "desc": "Vertical full-screen. 30 fps. Shorts max 60 s, Reels max 90 s.",
        "src_height": 1080, "size": (1080, 1920), "fps": 30,
        "crf": 20, "x264_preset": "veryfast", "abr": "192k",
    },
    "ig_feed": {
        "label": "Instagram Feed",
        "badge": "4:5 · 1080×1350",
        "desc": "Portrait post that takes the most room in the feed. 30 fps.",
        "src_height": 1080, "size": (1080, 1350), "fps": 30,
        "crf": 20, "x264_preset": "veryfast", "abr": "192k",
    },
    "square": {
        "label": "Square post",
        "badge": "1:1 · 1080×1080",
        "desc": "Works on Instagram, Facebook, LinkedIn and X. 30 fps.",
        "src_height": 1080, "size": (1080, 1080), "fps": 30,
        "crf": 20, "x264_preset": "veryfast", "abr": "192k",
    },
    "x_facebook": {
        "label": "X (Twitter) · Facebook 720p",
        "badge": "16:9 · 1280×720",
        "desc": "Smaller file, fast upload. 30 fps.",
        "src_height": 720, "size": (1280, 720), "fps": 30,
        "crf": 23, "x264_preset": "veryfast", "abr": "128k",
    },
    "whatsapp": {
        "label": "WhatsApp / Telegram (small)",
        "badge": "480p · small file",
        "desc": "Compressed to fit chat apps (bitrate capped around 1 Mbps).",
        "src_height": 480, "size": (854, 480), "fps": 30,
        "crf": 28, "x264_preset": "veryfast", "abr": "96k", "maxrate": "1000k",
    },
}


AUDIO_PRESETS = {
    "mp3_best": {
        "label": "MP3 · Best quality", "badge": "MP3 V0 · ~245 kbps",
        "desc": "Highest-quality MP3. Best all-round choice for music on any device.",
        "ext": "mp3", "suffix": "", "thumb": True,
        "args": ["-c:a", "libmp3lame", "-q:a", "0"],
    },
    "mp3_320": {
        "label": "MP3 · 320 kbps", "badge": "MP3 · 320 kbps",
        "desc": "Constant max bitrate. Required by some DJ software and car stereos.",
        "ext": "mp3", "suffix": " [320k]", "thumb": True,
        "args": ["-c:a", "libmp3lame", "-b:a", "320k"],
    },
    "mp3_128": {
        "label": "MP3 · Small", "badge": "MP3 · 128 kbps",
        "desc": "Small file for podcasts, speech, voice messages and chat apps.",
        "ext": "mp3", "suffix": " [128k]", "thumb": True,
        "args": ["-c:a", "libmp3lame", "-b:a", "128k"],
    },
    "m4a": {
        "label": "M4A (AAC) · iPhone / Apple Music", "badge": "AAC · 256 kbps",
        "desc": "Better quality than MP3 at the same size. Works on iPhone, Mac, Android.",
        "ext": "m4a", "suffix": "", "thumb": True,
        "args": ["-c:a", "aac", "-b:a", "256k"],
    },
    "opus": {
        "label": "Opus · Best quality per size", "badge": "Opus · 160 kbps",
        "desc": "Modern codec, closest to the YouTube original. Good for Discord, VLC, Android.",
        "ext": "opus", "suffix": "", "thumb": False,
        "args": ["-c:a", "libopus", "-b:a", "160k"],
    },
    "wav": {
        "label": "WAV · Video editing", "badge": "PCM 16-bit · 44.1 kHz",
        "desc": "Uncompressed. For CapCut, Premiere, DaVinci and DJ/audio editors. Large file.",
        "ext": "wav", "suffix": "", "thumb": False,
        "args": ["-c:a", "pcm_s16le", "-ar", "44100"],
    },
}


def public_audio_presets():
    return [
        {"key": k, "label": p["label"], "badge": p["badge"], "desc": p["desc"]}
        for k, p in AUDIO_PRESETS.items()
    ]


def public_presets():
    return [
        {"key": k, "label": p["label"], "badge": p["badge"], "desc": p["desc"]}
        for k, p in PRESETS.items()
    ]
