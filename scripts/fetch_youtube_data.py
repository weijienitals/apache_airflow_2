from googleapiclient.discovery import build
import json
import os

# ===== CONFIGURATION =====
API_KEY = ''  
TOPIC_FILE = '/Users/weijiechean/apache-airflow/dags/topic.txt'
OUTPUT_FILE = '/Users/weijiechean/apache-airflow/dags/financial_markets.json'

def read_topic():
    """Read the topic from topic.txt file"""
    with open(TOPIC_FILE, 'r') as file:
        topic = file.read().strip()
    return topic

def fetch_youtube_videos(topic, max_results=100):
    """Fetch video data from YouTube"""
    
    # Build YouTube API client
    youtube = build('youtube', 'v3', developerKey=API_KEY)
    
    videos_data = []
    next_page_token = None
    
    print(f"Fetching videos about: {topic}")
    
    # Keep fetching until we have at least 100 videos
    while len(videos_data) < max_results:
        # Search for videos
        search_response = youtube.search().list(
            q=topic,
            part='id',
            type='video',
            maxResults=50,  # Max per request is 50
            pageToken=next_page_token,
            order='relevance'
        ).execute()
        
        video_ids = [item['id']['videoId'] for item in search_response.get('items', [])]
        
        if not video_ids:
            break
        
        # Get detailed statistics for these videos
        videos_response = youtube.videos().list(
            part='snippet,statistics',
            id=','.join(video_ids)
        ).execute()
        
        # Extract the data we need
        for video in videos_response.get('items', []):
            video_info = {
                'video_id': video['id'],
                'title': video['snippet']['title'],
                'description': video['snippet']['description'],
                'number_of_views': int(video['statistics'].get('viewCount', 0)),
                'number_of_likes': int(video['statistics'].get('likeCount', 0)),
                'number_of_comments': int(video['statistics'].get('commentCount', 0)),
                'upload_date': video['snippet']['publishedAt'],
                'url': f"https://www.youtube.com/watch?v={video['id']}"
            }
            videos_data.append(video_info)
            
            print(f"Fetched: {len(videos_data)} videos", end='\r')
        
        # Check if there are more pages
        next_page_token = search_response.get('nextPageToken')
        if not next_page_token or len(videos_data) >= max_results:
            break
    
    print(f"\nTotal videos fetched: {len(videos_data)}")
    return videos_data[:max_results]  # Return exactly 100 videos

def save_to_json(data, filename):
    """Save data to JSON file"""
    with open(filename, 'w', encoding='utf-8') as file:
        json.dump(data, file, indent=2, ensure_ascii=False)
    print(f"Data saved to {filename}")

def main():
    # Read topic from file
    topic = read_topic()
    print(f"Topic: {topic}")
    
    # Fetch videos
    videos = fetch_youtube_videos(topic, max_results=100)
    
    # Save to JSON
    save_to_json(videos, OUTPUT_FILE)
    print("Done!")

if __name__ == "__main__":
    main()
