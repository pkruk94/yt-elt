import os
import requests

from dotenv import load_dotenv

load_dotenv(dotenv_path="./.env")

API_KEY = os.getenv("API_KEY")
CHANNEL_HANDLER = "MrBeast"
MAX_RESULTS = 50

def get_playlist_id():
    try:
        url = f"https://youtube.googleapis.com/youtube/v3/channels?part=contentDetails&forHandle={CHANNEL_HANDLER}&key={API_KEY}"
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        channel_items = data['items'][0]
        channel_playlist_id = channel_items['contentDetails']['relatedPlaylists']['uploads']
        print(channel_playlist_id)
        return  channel_playlist_id
    except requests.exceptions.RequestException as e:
        raise e


playlist_id = get_playlist_id()

def get_video_id(playlist_id):
    try:
        video_ids = []
        pageToken = None
        base_url = f"https://youtube.googleapis.com/youtube/v3/playlistItems?part=contentDetails&maxResults={MAX_RESULTS}&playlistId={playlist_id}&key={API_KEY}"

        while True:
            url = base_url
            if pageToken:
                url += f"&pageToken={pageToken}"
            response = requests.get(url)
            response.raise_for_status()
            data = response.json()

            for item in data.get('items', []):
                vide_id = item['contentDetails']['videoId']
                video_ids.append(vide_id)

            pageToken = data.get('nextPageToken')

            if not pageToken:
                break

        return video_ids
    except requests.exceptions.RequestException as e:
        raise e


if __name__ == "__main__":
    print("Function will be executed")
    playlist_id = get_playlist_id()
    print(get_video_id(playlist_id))