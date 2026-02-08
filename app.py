import streamlit as st
import asyncio
import os
import re
import sqlite3
import pandas as pd
from dataclasses import dataclass, asdict
from playwright.async_api import async_playwright
from datetime import datetime
from urllib.parse import unquote
import threading
import queue
import time
from io import BytesIO


# ============================================================================
# DATABASE CLASS
# ============================================================================

class ScraperDatabase:
    """SQLite database for storing scraped businesses and preventing duplicates."""
    
    def __init__(self, db_path: str = "scraper_data.db"):
        self.db_path = db_path
        self._init_database()
    
    def _init_database(self):
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS businesses (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                address TEXT,
                website TEXT,
                phone_number TEXT,
                rating TEXT,
                reviews_count TEXT,
                category TEXT,
                hours TEXT,
                search_query TEXT,
                region TEXT,
                scraped_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                name_key TEXT,
                phone_key TEXT,
                address_key TEXT
            )
        ''')
        
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_phone_key ON businesses(phone_key)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_name_key ON businesses(name_key)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_address_key ON businesses(address_key)')
        
        conn.commit()
        conn.close()
    
    @staticmethod
    def normalize_phone(phone: str) -> str:
        if not phone:
            return ""
        return re.sub(r'\D', '', phone)
    
    @staticmethod
    def normalize_name(name: str) -> str:
        if not name:
            return ""
        normalized = name.lower().strip()
        normalized = re.sub(r'\s+', ' ', normalized)
        return normalized
    
    @staticmethod
    def normalize_address(address: str) -> str:
        if not address:
            return ""
        normalized = address.lower().strip()
        normalized = re.sub(r'\s+', ' ', normalized)
        return normalized
    
    def is_duplicate(self, name: str, phone: str, address: str) -> bool:
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        phone_key = self.normalize_phone(phone)
        name_key = self.normalize_name(name)
        address_key = self.normalize_address(address)
        
        if phone_key and len(phone_key) >= 7:
            cursor.execute('SELECT id FROM businesses WHERE phone_key = ?', (phone_key,))
            if cursor.fetchone():
                conn.close()
                return True
        
        if name_key and address_key:
            cursor.execute('SELECT id FROM businesses WHERE name_key = ? AND address_key = ?', (name_key, address_key))
            if cursor.fetchone():
                conn.close()
                return True
        
        if name_key:
            cursor.execute('SELECT id FROM businesses WHERE name_key = ?', (name_key,))
            if cursor.fetchone():
                conn.close()
                return True
        
        conn.close()
        return False
    
    def add_business(self, business: dict, search_query: str = "", region: str = "") -> bool:
        name = business.get('name', '')
        phone = business.get('phone_number', '')
        address = business.get('address', '')
        
        if self.is_duplicate(name, phone, address):
            return False
        
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT INTO businesses (
                name, address, website, phone_number, rating, 
                reviews_count, category, hours, search_query, region,
                name_key, phone_key, address_key
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            name, address, business.get('website', ''), phone,
            business.get('rating', ''), business.get('reviews_count', ''),
            business.get('category', ''), business.get('hours', ''),
            search_query, region,
            self.normalize_name(name), self.normalize_phone(phone),
            self.normalize_address(address)
        ))
        
        conn.commit()
        conn.close()
        return True
    
    def get_stats(self) -> dict:
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute('SELECT COUNT(*) FROM businesses')
        total = cursor.fetchone()[0]
        cursor.execute('SELECT region, COUNT(*) FROM businesses GROUP BY region')
        by_region = dict(cursor.fetchall())
        conn.close()
        return {'total': total, 'by_region': by_region}
    
    def get_all_businesses(self) -> list:
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute('''
            SELECT name, address, website, phone_number, rating, 
                   reviews_count, category, hours, region, scraped_at
            FROM businesses ORDER BY scraped_at DESC
        ''')
        columns = ['name', 'address', 'website', 'phone_number', 'rating', 
                   'reviews_count', 'category', 'hours', 'region', 'scraped_at']
        businesses = [dict(zip(columns, row)) for row in cursor.fetchall()]
        conn.close()
        return businesses
    
    def clear_database(self):
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute('DELETE FROM businesses')
        conn.commit()
        conn.close()


# ============================================================================
# DATA CLASS
# ============================================================================

@dataclass
class Business:
    name: str = ""
    address: str = ""
    website: str = ""
    phone_number: str = ""
    rating: str = ""
    reviews_count: str = ""
    category: str = ""
    hours: str = ""


# ============================================================================
# SCRAPER FUNCTION (async)
# ============================================================================

async def scrape_google_maps_async(search_query: str, total_results: int, db: ScraperDatabase, 
                                    progress_callback=None, log_callback=None):
    """Async scraper function with callbacks for Streamlit integration."""
    
    def log(msg):
        if log_callback:
            log_callback(msg)
    
    def update_progress(pct, msg=""):
        if progress_callback:
            progress_callback(pct, msg)
    
    scraped = []
    
    async with async_playwright() as p:
        log(f"🚀 Starting scraper for: {search_query}")
        log(f"📊 Target: {total_results} new businesses")
        
        browser = await p.chromium.launch(
            headless=True,  # Run headless for Streamlit
            args=['--disable-blink-features=AutomationControlled']
        )
        
        context = await browser.new_context(
            viewport={'width': 1920, 'height': 1080},
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        )
        
        page = await context.new_page()
        
        search_encoded = search_query.replace(" ", "+")
        url = f"https://www.google.com/maps/search/{search_encoded}"
        
        log("📍 Opening Google Maps...")
        update_progress(0.05, "Opening Google Maps...")
        await page.goto(url, timeout=60000)
        await page.wait_for_timeout(4000)
        
        # Handle consent
        log("🔐 Handling consent popup...")
        try:
            for text in ['Accept all', 'Reject all', 'Accept', 'Reject']:
                try:
                    btn = page.locator(f'button:has-text("{text}")').first
                    if await btn.is_visible(timeout=1500):
                        await btn.click()
                        await page.wait_for_timeout(2000)
                        break
                except:
                    pass
        except:
            pass
        
        # Wait for listings
        log("🔍 Loading search results...")
        update_progress(0.1, "Loading search results...")
        try:
            await page.wait_for_selector('div[role="feed"]', timeout=15000)
            log("✅ Results found!")
        except:
            log("❌ No results found")
            await browser.close()
            return []
        
        # Scroll to load listings
        log("📜 Scrolling to load more listings...")
        update_progress(0.15, "Scrolling to load listings...")
        
        feed = page.locator('div[role="feed"]').first
        previous_count = 0
        stall_count = 0
        scroll_attempts = 0
        
        while stall_count < 15 and scroll_attempts < 100:
            scroll_attempts += 1
            
            try:
                await feed.evaluate('el => el.scrollTo(0, el.scrollHeight)')
            except:
                pass
            
            await page.wait_for_timeout(1000)
            
            try:
                await page.mouse.wheel(0, 3000)
            except:
                pass
            
            await page.wait_for_timeout(1500)
            
            links = await page.locator('a[href*="/maps/place/"]').all()
            current_count = len(links)
            
            if current_count > previous_count:
                log(f"   → Loaded {current_count} listings...")
                update_progress(0.15 + (0.15 * min(current_count / (total_results + 50), 1)), 
                        f"Loaded {current_count} listings...")
                previous_count = current_count
                stall_count = 0
            else:
                stall_count += 1
                try:
                    end_msg = page.locator('text="You\'ve reached the end of the list"').first
                    if await end_msg.is_visible(timeout=500):
                        log("📋 Reached end of results")
                        break
                except:
                    pass
            
            if current_count >= total_results + 30:
                break
        
        log(f"✅ Total loaded: {previous_count} listings")
        
        # Scroll back to top
        try:
            await feed.evaluate('el => el.scrollTo(0, 0)')
            await page.wait_for_timeout(1000)
        except:
            pass
        
        region = search_query.lower()
        
        # Extract business details
        log("📋 Extracting business details...")
        update_progress(0.35, "Extracting business details...")
        
        scraped_names = set()
        scraped_phones = set()
        skipped_duplicates = 0
        new_businesses = 0
        
        listing_links = await page.locator('a[href*="/maps/place/"]').all()
        
        unique_links = []
        seen_url_names = set()
        
        for link in listing_links:
            try:
                href = await link.get_attribute('href')
                if href:
                    match = re.search(r'/maps/place/([^/]+)', href)
                    if match:
                        name = unquote(match.group(1)).replace('+', ' ')
                        name_key = name.lower().strip()
                        if name_key not in seen_url_names:
                            seen_url_names.add(name_key)
                            unique_links.append((link, name))
            except:
                continue
        
        total_available = len(unique_links)
        log(f"🔍 Processing {total_available} unique listings...")
        
        last_extracted_name = ""
        
        for idx, (link, url_name) in enumerate(unique_links, 1):
            if new_businesses >= total_results:
                log(f"✅ Found {total_results} new businesses!")
                break
            
            try:
                try:
                    await link.scroll_into_view_if_needed()
                    await page.wait_for_timeout(200)
                except:
                    pass
                
                await link.click()
                await page.wait_for_timeout(1200)
                
                biz = Business()
                
                for attempt in range(6):
                    try:
                        h1 = page.locator('h1').first
                        if await h1.is_visible(timeout=500):
                            name = (await h1.inner_text()).strip()
                            if name and name.lower() not in ['results', 'google maps', ''] and name != last_extracted_name:
                                biz.name = name
                                break
                    except:
                        pass
                    await page.wait_for_timeout(300)
                
                if not biz.name:
                    biz.name = url_name
                
                last_extracted_name = biz.name
                
                name_key = biz.name.lower().strip()
                if name_key in scraped_names:
                    continue
                
                # Extract address
                try:
                    addr = page.locator('button[data-item-id="address"]').first
                    if await addr.is_visible(timeout=800):
                        biz.address = (await addr.inner_text()).strip()
                except:
                    pass
                
                # Extract website
                try:
                    web = page.locator('a[data-item-id="authority"]').first
                    if await web.is_visible(timeout=500):
                        biz.website = await web.get_attribute('href') or ""
                except:
                    pass
                
                # Extract phone
                try:
                    phone = page.locator('button[data-item-id^="phone"]').first
                    if await phone.is_visible(timeout=800):
                        aria = await phone.get_attribute('aria-label')
                        if aria:
                            ph = re.search(r'[\d\s\-\+\(\)]{7,}', aria)
                            if ph:
                                biz.phone_number = ph.group(0).strip()
                except:
                    pass
                
                phone_key = re.sub(r'\D', '', biz.phone_number) if biz.phone_number else ""
                if phone_key and phone_key in scraped_phones:
                    continue
                
                # Database deduplication check
                if db.is_duplicate(biz.name, biz.phone_number, biz.address):
                    skipped_duplicates += 1
                    log(f"   ⊘ Skip (duplicate): {biz.name[:40]}")
                    continue
                
                # Extract rating
                try:
                    rat = page.locator('span[role="img"][aria-label*="star"]').first
                    if await rat.is_visible(timeout=400):
                        aria = await rat.get_attribute('aria-label')
                        if aria:
                            m = re.search(r'(\d+\.?\d*)', aria)
                            if m:
                                biz.rating = m.group(1)
                except:
                    pass
                
                # Extract reviews
                try:
                    rev = page.locator('button[aria-label*="review"]').first
                    if await rev.is_visible(timeout=400):
                        aria = await rev.get_attribute('aria-label')
                        if aria:
                            nums = re.findall(r'[\d,]+', aria)
                            if nums:
                                biz.reviews_count = nums[0].replace(',', '')
                except:
                    pass
                
                # Save
                scraped_names.add(name_key)
                if phone_key:
                    scraped_phones.add(phone_key)
                scraped.append(biz)
                new_businesses += 1
                
                db.add_business(asdict(biz), search_query, region)
                
                log(f"   ✅ NEW ({new_businesses}/{total_results}): {biz.name[:40]}")
                update_progress(0.35 + (0.55 * new_businesses / total_results), 
                        f"Found {new_businesses}/{total_results} new businesses")
                
            except Exception as e:
                continue
        
        await browser.close()
        
        log(f"\n🎉 Scraping complete!")
        log(f"   New: {new_businesses} | Duplicates skipped: {skipped_duplicates}")
        update_progress(1.0, "Complete!")
        
        return scraped


def run_scraper_sync(search_query: str, total_results: int, db: ScraperDatabase,
                     progress_callback=None, log_callback=None):
    """Run the async scraper in a synchronous context."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(
            scrape_google_maps_async(search_query, total_results, db, progress_callback, log_callback)
        )
    finally:
        loop.close()


# ============================================================================
# STREAMLIT APP
# ============================================================================

st.set_page_config(
    page_title="Google Maps Scraper",
    page_icon="🗺️",
    layout="wide"
)

# Custom CSS
st.markdown("""
<style>
    .main-header {
        font-size: 2.5rem;
        font-weight: bold;
        background: linear-gradient(90deg, #4285f4, #34a853, #fbbc05, #ea4335);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        text-align: center;
        margin-bottom: 1rem;
    }
    .stats-card {
        background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
        padding: 1.5rem;
        border-radius: 10px;
        color: white;
        text-align: center;
    }
    .log-container {
        background: #1e1e1e;
        color: #00ff00;
        padding: 1rem;
        border-radius: 8px;
        font-family: monospace;
        height: 300px;
        overflow-y: auto;
    }
</style>
""", unsafe_allow_html=True)

# Header
st.markdown('<h1 class="main-header">🗺️ Google Maps Dental Clinic Scraper</h1>', unsafe_allow_html=True)
st.markdown("---")

# Initialize database
db = ScraperDatabase()

# Sidebar with stats
with st.sidebar:
    st.header("📊 Database Stats")
    stats = db.get_stats()
    
    st.metric("Total Records", stats['total'])
    
    if stats['by_region']:
        st.subheader("By Region")
        for region, count in sorted(stats['by_region'].items(), key=lambda x: -x[1])[:10]:
            st.text(f"• {region[:30]}: {count}")
    
    st.markdown("---")
    
    if st.button("🗑️ Clear Database", type="secondary"):
        db.clear_database()
        st.success("Database cleared!")
        st.rerun()
    
    if st.button("📥 Export All Data"):
        all_data = db.get_all_businesses()
        if all_data:
            df = pd.DataFrame(all_data)
            output = BytesIO()
            with pd.ExcelWriter(output, engine='openpyxl') as writer:
                df.to_excel(writer, index=False, sheet_name='All_Data')
            output.seek(0)
            st.download_button(
                "⬇️ Download Excel",
                output,
                "all_scraped_data.xlsx",
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
            )
        else:
            st.warning("No data to export")

# Main content
col1, col2 = st.columns([2, 1])

with col1:
    st.subheader("🔍 Search Settings")
    
    # Business type selection
    business_type = st.selectbox(
        "Business Type",
        ["Dental Clinic", "Dentist", "Hospital", "Doctor", "Clinic", "Custom..."],
        index=0
    )
    
    if business_type == "Custom...":
        business_type = st.text_input("Enter custom business type", "Dental Clinic")
    
    # Location input
    location = st.text_input(
        "📍 Enter Location",
        placeholder="e.g., Jaipur, Delhi, Mumbai, Bangalore...",
        help="Enter city name or specific area"
    )
    
    # Number of results
    num_results = st.slider(
        "📊 Number of Results to Scrape",
        min_value=5,
        max_value=200,
        value=50,
        step=5,
        help="How many NEW businesses to find (duplicates will be skipped)"
    )

with col2:
    st.subheader("⚙️ Options")
    
    headless = st.checkbox("Run in background (headless)", value=True)
    
    st.info(f"""
    **Search Query:**  
    `{business_type} {location}`
    
    **Will find:** {num_results} NEW businesses  
    **Existing records:** {stats['total']}
    """)

st.markdown("---")

# Scraping section
if st.button("🚀 Start Scraping", type="primary", use_container_width=True, disabled=not location):
    if not location:
        st.error("Please enter a location!")
    else:
        search_query = f"{business_type} {location}"
        
        # Create placeholders
        progress_bar = st.progress(0, text="Starting...")
        status_text = st.empty()
        log_container = st.empty()
        
        logs = []
        
        def log_callback(msg):
            logs.append(msg)
            log_container.code('\n'.join(logs[-20:]), language="")
        
        def progress_callback(pct, msg):
            progress_bar.progress(pct, text=msg)
            status_text.markdown(f"**Status:** {msg}")
        
        # Run scraper
        with st.spinner("Scraping in progress..."):
            results = run_scraper_sync(
                search_query, 
                num_results, 
                db,
                progress_callback,
                log_callback
            )
        
        if results:
            st.success(f"✅ Successfully scraped {len(results)} new businesses!")
            
            # Show results
            st.subheader("📋 Scraped Results")
            df = pd.DataFrame([asdict(b) for b in results])
            st.dataframe(df, use_container_width=True)
            
            # Download button - use BytesIO for proper Excel export
            output = BytesIO()
            with pd.ExcelWriter(output, engine='openpyxl') as writer:
                df.to_excel(writer, index=False, sheet_name='Results')
            output.seek(0)
            
            st.download_button(
                "⬇️ Download Results (Excel)",
                output,
                f"dental_clinics_{location.replace(' ', '_')}.xlsx",
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True
            )
        else:
            st.warning("No new results found. All businesses may already be in the database.")

# Display existing data
st.markdown("---")
st.subheader("📚 Database Records")

all_data = db.get_all_businesses()
if all_data:
    df = pd.DataFrame(all_data)
    
    # Filter by region
    regions = ["All"] + list(df['region'].unique())
    selected_region = st.selectbox("Filter by Region", regions)
    
    if selected_region != "All":
        df = df[df['region'] == selected_region]
    
    st.dataframe(df, use_container_width=True)
    st.caption(f"Showing {len(df)} records")
else:
    st.info("No data in database yet. Start scraping to add records!")

# Footer
st.markdown("---")
st.markdown("""
<div style="text-align: center; color: #666;">
    <small>Built with Streamlit • Data stored locally in SQLite</small>
</div>
""", unsafe_allow_html=True)
