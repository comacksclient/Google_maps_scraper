import asyncio
import os
import argparse
import re
import sqlite3
import pandas as pd
from dataclasses import dataclass, asdict
from playwright.async_api import async_playwright
from datetime import datetime
from urllib.parse import unquote


# ============================================================================
# DATABASE CLASS - Handles SQLite storage for deduplication
# ============================================================================

class ScraperDatabase:
    """SQLite database for storing scraped businesses and preventing duplicates."""
    
    def __init__(self, db_path: str = "scraper_data.db"):
        self.db_path = db_path
        self._init_database()
    
    def _init_database(self):
        """Initialize the database with required tables."""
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
                
                -- Normalized keys for deduplication
                name_key TEXT,
                phone_key TEXT,
                address_key TEXT
            )
        ''')
        
        # Create indexes for fast lookups
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_phone_key ON businesses(phone_key)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_name_key ON businesses(name_key)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_address_key ON businesses(address_key)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_region ON businesses(region)')
        
        conn.commit()
        conn.close()
    
    @staticmethod
    def normalize_phone(phone: str) -> str:
        """Normalize phone number by removing non-digits."""
        if not phone:
            return ""
        return re.sub(r'\D', '', phone)
    
    @staticmethod
    def normalize_name(name: str) -> str:
        """Normalize business name for comparison."""
        if not name:
            return ""
        # Lowercase, remove extra spaces, remove common suffixes
        normalized = name.lower().strip()
        normalized = re.sub(r'\s+', ' ', normalized)
        return normalized
    
    @staticmethod
    def normalize_address(address: str) -> str:
        """Normalize address for comparison."""
        if not address:
            return ""
        # Lowercase, remove extra spaces
        normalized = address.lower().strip()
        normalized = re.sub(r'\s+', ' ', normalized)
        return normalized
    
    def is_duplicate(self, name: str, phone: str, address: str) -> bool:
        """
        Check if a business already exists in the database.
        Uses phone number as primary key (most reliable).
        Falls back to name + address combination.
        """
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        phone_key = self.normalize_phone(phone)
        name_key = self.normalize_name(name)
        address_key = self.normalize_address(address)
        
        # Priority 1: Check by phone (most reliable if available)
        if phone_key and len(phone_key) >= 7:
            cursor.execute('SELECT id FROM businesses WHERE phone_key = ?', (phone_key,))
            if cursor.fetchone():
                conn.close()
                return True
        
        # Priority 2: Check by name + address combination
        if name_key and address_key:
            cursor.execute('''
                SELECT id FROM businesses 
                WHERE name_key = ? AND address_key = ?
            ''', (name_key, address_key))
            if cursor.fetchone():
                conn.close()
                return True
        
        # Priority 3: Check by exact name match (for same region)
        if name_key:
            cursor.execute('SELECT id FROM businesses WHERE name_key = ?', (name_key,))
            if cursor.fetchone():
                conn.close()
                return True
        
        conn.close()
        return False
    
    def add_business(self, business: dict, search_query: str = "", region: str = "") -> bool:
        """Add a business to the database. Returns True if added, False if duplicate."""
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
            name,
            address,
            business.get('website', ''),
            phone,
            business.get('rating', ''),
            business.get('reviews_count', ''),
            business.get('category', ''),
            business.get('hours', ''),
            search_query,
            region,
            self.normalize_name(name),
            self.normalize_phone(phone),
            self.normalize_address(address)
        ))
        
        conn.commit()
        conn.close()
        return True
    
    def get_stats(self) -> dict:
        """Get database statistics."""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('SELECT COUNT(*) FROM businesses')
        total = cursor.fetchone()[0]
        
        cursor.execute('SELECT COUNT(DISTINCT region) FROM businesses')
        regions = cursor.fetchone()[0]
        
        cursor.execute('SELECT region, COUNT(*) FROM businesses GROUP BY region')
        by_region = dict(cursor.fetchall())
        
        conn.close()
        return {'total': total, 'regions': regions, 'by_region': by_region}
    
    def get_all_businesses(self, region: str = None) -> list:
        """Get all businesses, optionally filtered by region."""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        if region:
            cursor.execute('''
                SELECT name, address, website, phone_number, rating, 
                       reviews_count, category, hours 
                FROM businesses WHERE region = ?
            ''', (region,))
        else:
            cursor.execute('''
                SELECT name, address, website, phone_number, rating, 
                       reviews_count, category, hours 
                FROM businesses
            ''')
        
        columns = ['name', 'address', 'website', 'phone_number', 'rating', 
                   'reviews_count', 'category', 'hours']
        businesses = [dict(zip(columns, row)) for row in cursor.fetchall()]
        
        conn.close()
        return businesses
    
    def clear_database(self):
        """Clear all data from the database."""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute('DELETE FROM businesses')
        conn.commit()
        conn.close()
        print("✓ Database cleared!")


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
# SCRAPER FUNCTION
# ============================================================================

async def scrape_google_maps(search_query: str, total_results: int = 100, db: ScraperDatabase = None):
    """
    Scrape Google Maps dental clinics with accurate data extraction.
    Uses a click-and-wait approach with proper panel detection.
    Integrates with SQLite database for deduplication.
    """
    async with async_playwright() as p:
        print(f"\n{'='*70}")
        print(f"GOOGLE MAPS DENTAL CLINIC SCRAPER")
        print(f"{'='*70}")
        print(f"Search: {search_query}")
        print(f"Target: {total_results} unique businesses")
        if db:
            stats = db.get_stats()
            print(f"Database: {stats['total']} existing records")
        print(f"{'='*70}\n")
        
        browser = await p.chromium.launch(
            headless=False,
            args=['--disable-blink-features=AutomationControlled']
        )
        
        context = await browser.new_context(
            viewport={'width': 1920, 'height': 1080},
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        )
        
        page = await context.new_page()
        
        # Navigate to search
        search_encoded = search_query.replace(" ", "+")
        url = f"https://www.google.com/maps/search/{search_encoded}"
        
        print(f"[STEP 1] Opening Google Maps...")
        await page.goto(url, timeout=60000)
        await page.wait_for_timeout(4000)
        
        # Handle consent popup
        print(f"[STEP 2] Handling consent...")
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
        print(f"          ✓ Done\n")
        
        # Wait for listings to appear
        print(f"[STEP 3] Loading search results...")
        try:
            await page.wait_for_selector('div[role="feed"]', timeout=15000)
            print(f"          ✓ Results found\n")
        except:
            print(f"          ✗ ERROR: No results found!")
            await browser.close()
            return []
        
        # Scroll to load listings - AGGRESSIVE scrolling for 100+ results
        print(f"[STEP 4] Scrolling to load all listings...")
        print(f"          Target: {total_results}+ listings (this may take 2-3 minutes)\n")
        
        feed = page.locator('div[role="feed"]').first
        previous_count = 0
        stall_count = 0
        scroll_attempts = 0
        max_scrolls = 100  # Maximum scroll attempts
        
        while stall_count < 15 and scroll_attempts < max_scrolls:
            scroll_attempts += 1
            
            # Try multiple scroll strategies
            try:
                # Strategy 1: JavaScript scroll
                await feed.evaluate('el => el.scrollTo(0, el.scrollHeight)')
            except:
                pass
            
            await page.wait_for_timeout(1000)
            
            try:
                # Strategy 2: Mouse wheel scroll
                await page.mouse.wheel(0, 3000)
            except:
                pass
            
            await page.wait_for_timeout(1500)
            
            # Count unique place links
            links = await page.locator('a[href*="/maps/place/"]').all()
            current_count = len(links)
            
            if current_count > previous_count:
                print(f"          → Loaded {current_count} listings... (scroll #{scroll_attempts})")
                previous_count = current_count
                stall_count = 0
            else:
                stall_count += 1
                # Check if we hit the end of results
                try:
                    end_msg = page.locator('text="You\'ve reached the end of the list"').first
                    if await end_msg.is_visible(timeout=500):
                        print(f"          ✓ Reached end of Google Maps results")
                        break
                except:
                    pass
            
            # Stop when we have enough
            if current_count >= total_results + 30:
                break
        
        print(f"\n          ✓ Total loaded: {previous_count} listings")
        
        # Scroll back to top
        try:
            await feed.evaluate('el => el.scrollTo(0, 0)')
            await page.wait_for_timeout(1000)
        except:
            pass
        
        # Extract region from search query for database
        region = search_query.lower()
        
        # Scrape by clicking each listing
        print(f"[STEP 5] Extracting business details (with deduplication)...\n")
        
        scraped = []
        scraped_names = set()
        scraped_phones = set()
        skipped_duplicates = 0
        new_businesses = 0
        
        # Get listing links again after scroll
        listing_links = await page.locator('a[href*="/maps/place/"]').all()
        
        # Build unique list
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
        print(f"          Found {total_available} listings, looking for {total_results} NEW businesses...\n")
        
        last_extracted_name = ""
        
        # Process ALL listings until we find enough NEW businesses
        for idx, (link, url_name) in enumerate(unique_links, 1):
            # Stop if we have enough new businesses
            if new_businesses >= total_results:
                print(f"\n          ✓ Found {total_results} new businesses, stopping.")
                break
            try:
                # Scroll link into view
                try:
                    await link.scroll_into_view_if_needed()
                    await page.wait_for_timeout(200)
                except:
                    pass
                
                # Click on the listing
                await link.click()
                
                # Wait for panel to load/update
                await page.wait_for_timeout(1200)
                
                biz = Business()
                
                # Wait for h1 to change (indicates new panel loaded)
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
                
                # Skip duplicate names (session-level)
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
                
                # Skip duplicate phones (session-level)
                phone_key = re.sub(r'\D', '', biz.phone_number) if biz.phone_number else ""
                if phone_key and phone_key in scraped_phones:
                    continue
                
                # ========== DATABASE DEDUPLICATION CHECK ==========
                if db:
                    if db.is_duplicate(biz.name, biz.phone_number, biz.address):
                        skipped_duplicates += 1
                        print(f"          [{idx}/{total_available}] ⊘ SKIP (already in DB): {biz.name[:40]}")
                        continue
                # ==================================================
                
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
                
                # Save to session tracking
                scraped_names.add(name_key)
                if phone_key:
                    scraped_phones.add(phone_key)
                scraped.append(biz)
                new_businesses += 1
                
                # ========== SAVE TO DATABASE ==========
                if db:
                    db.add_business(asdict(biz), search_query, region)
                # ======================================
                
                # Log
                status = f"[{idx}/{total_available}] ✓ NEW ({new_businesses}/{total_results}): {biz.name[:35]}"
                if biz.phone_number:
                    status += f" | {biz.phone_number}"
                if biz.rating:
                    status += f" | ⭐{biz.rating}"
                print(f"          {status}")
                
            except Exception as e:
                print(f"          [{idx}/{to_scrape}] ✗ Error: {str(e)[:40]}")
                continue
        
        await browser.close()
        
        print(f"\n{'='*70}")
        print(f"✓ SCRAPING COMPLETE")
        print(f"{'='*70}")
        print(f"New businesses scraped: {new_businesses}")
        print(f"Duplicates skipped: {skipped_duplicates}")
        if db:
            stats = db.get_stats()
            print(f"Total in database: {stats['total']}")
        print(f"{'='*70}\n")
        
        return scraped


# ============================================================================
# EXCEL EXPORT FUNCTION
# ============================================================================

def save_to_excel(businesses: list, search_query: str):
    """Save scraped businesses to Excel file."""
    if not businesses:
        print("⚠ No NEW data to save!")
        return None
    
    df = pd.DataFrame([asdict(b) if hasattr(b, '__dataclass_fields__') else b for b in businesses])
    
    # Final cleanup - remove any remaining duplicates
    original = len(df)
    df['_name_key'] = df['name'].str.lower().str.strip()
    df['_phone_key'] = df['phone_number'].apply(lambda x: re.sub(r'\D', '', str(x)) if x else '')
    
    df = df.drop_duplicates(subset=['_name_key'], keep='first')
    
    # Also dedupe by phone for entries with phone
    with_phone = df[df['_phone_key'] != ''].drop_duplicates(subset=['_phone_key'], keep='first')
    no_phone = df[df['_phone_key'] == '']
    df = pd.concat([with_phone, no_phone], ignore_index=True)
    
    df = df.drop(columns=['_name_key', '_phone_key'])
    
    removed = original - len(df)
    if removed > 0:
        print(f"⚠ Removed {removed} duplicates in final cleanup")
    
    os.makedirs("output", exist_ok=True)
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    safe_query = search_query.replace(" ", "_").replace("/", "-")[:40]
    filename = f"output/maps_{safe_query}_{timestamp}.xlsx"
    
    with pd.ExcelWriter(filename, engine='openpyxl') as writer:
        df.to_excel(writer, index=False, sheet_name='Businesses')
        
        ws = writer.sheets['Businesses']
        for i, col in enumerate(df.columns):
            max_len = max(df[col].astype(str).map(len).max(), len(col)) + 2
            ws.column_dimensions[chr(65 + i)].width = min(max_len, 60)
    
    print(f"{'='*70}")
    print(f"✓ FILE SAVED: {filename}")
    print(f"{'='*70}")
    print(f"Total unique records: {len(df)}")
    print(f"Columns: {', '.join(df.columns.tolist())}")
    print(f"{'='*70}\n")
    
    return filename


# ============================================================================
# MAIN FUNCTION
# ============================================================================

async def main():
    parser = argparse.ArgumentParser(
        description="Google Maps Bulk Scraper with SQLite Deduplication",
        epilog="""
Examples:
  Single search:   python scraper.py -s "Dental Clinic Jaipur" -t 120
  Bulk from file:  python scraper.py -f queries.txt -t 120
  Fresh scrape:    python scraper.py -s "Dental Clinic Delhi" -t 100 --fresh
  Export all data: python scraper.py --export-all
  View stats:      python scraper.py --stats
  
queries.txt format (one search per line):
  Dental Clinic Jaipur
  Dental Clinic Delhi
  Dental Clinic Mumbai
        """
    )
    
    parser.add_argument("-s", "--search", type=str,
                       help="Single search query")
    parser.add_argument("-f", "--file", type=str,
                       help="File with search queries (one per line)")
    parser.add_argument("-t", "--total", type=int, default=120,
                       help="Results per search (default: 120)")
    parser.add_argument("--combine", action="store_true",
                       help="Combine all results into one Excel file")
    parser.add_argument("--db-path", type=str, default="scraper_data.db",
                       help="Path to SQLite database (default: scraper_data.db)")
    parser.add_argument("--fresh", action="store_true",
                       help="Clear database and start fresh (ignores existing data)")
    parser.add_argument("--no-db", action="store_true",
                       help="Disable database deduplication")
    parser.add_argument("--export-all", action="store_true",
                       help="Export all database records to Excel")
    parser.add_argument("--stats", action="store_true",
                       help="Show database statistics")
    
    args = parser.parse_args()
    
    # Initialize database
    db = None
    if not args.no_db:
        db = ScraperDatabase(args.db_path)
        
        # Show stats if requested
        if args.stats:
            stats = db.get_stats()
            print(f"\n{'='*70}")
            print(f"DATABASE STATISTICS")
            print(f"{'='*70}")
            print(f"Database: {args.db_path}")
            print(f"Total records: {stats['total']}")
            print(f"Regions: {stats['regions']}")
            if stats['by_region']:
                print(f"\nBy region:")
                for region, count in sorted(stats['by_region'].items(), key=lambda x: -x[1]):
                    print(f"  • {region}: {count} businesses")
            print(f"{'='*70}\n")
            return
        
        # Export all if requested
        if args.export_all:
            businesses = db.get_all_businesses()
            if businesses:
                save_to_excel(businesses, "ALL_DATABASE_EXPORT")
            else:
                print("⚠ Database is empty!")
            return
        
        # Fresh start if requested
        if args.fresh:
            print("\n⚠ FRESH MODE: Clearing existing database...")
            db.clear_database()
    
    if not args.search and not args.file:
        print("Error: Provide either -s (single search) or -f (file with queries)")
        parser.print_help()
        return
    
    args.total = max(1, min(args.total, 300))
    
    # Build list of queries
    queries = []
    if args.search:
        queries.append(args.search)
    if args.file:
        if os.path.exists(args.file):
            with open(args.file, 'r', encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith('#'):
                        queries.append(line)
            print(f"✓ Loaded {len(queries)} queries from {args.file}")
        else:
            print(f"Error: File not found: {args.file}")
            return
    
    if not queries:
        print("Error: No queries to process")
        return
    
    # Show database info
    if db:
        stats = db.get_stats()
        print(f"\n{'='*70}")
        print(f"DATABASE: {args.db_path}")
        print(f"Existing records: {stats['total']}")
        print(f"{'='*70}")
    
    print(f"\n{'='*70}")
    print(f"BULK SCRAPING: {len(queries)} searches × {args.total} results each")
    print(f"{'='*70}\n")
    
    all_businesses = []
    saved_files = []
    
    for i, query in enumerate(queries, 1):
        print(f"\n[QUERY {i}/{len(queries)}] {query}")
        print(f"{'-'*70}")
        
        businesses = await scrape_google_maps(query, args.total, db)
        
        if businesses:
            filename = save_to_excel(businesses, query)
            saved_files.append(filename)
            all_businesses.extend(businesses)
        else:
            print(f"⚠ No NEW results for: {query} (all may be duplicates)")
        
        # Small delay between searches to avoid rate limiting
        if i < len(queries):
            print(f"\n⏳ Waiting 5 seconds before next search...")
            await asyncio.sleep(5)
    
    # Combine all into one file if requested
    if args.combine and all_businesses:
        print(f"\n{'='*70}")
        print(f"COMBINING ALL RESULTS")
        print(f"{'='*70}")
        
        df = pd.DataFrame([asdict(b) for b in all_businesses])
        
        # Deduplicate
        df['_n'] = df['name'].str.lower().str.strip()
        df['_p'] = df['phone_number'].apply(lambda x: re.sub(r'\D', '', str(x)) if x else '')
        df = df.drop_duplicates(subset=['_n'], keep='first')
        with_ph = df[df['_p'] != ''].drop_duplicates(subset=['_p'], keep='first')
        no_ph = df[df['_p'] == '']
        df = pd.concat([with_ph, no_ph], ignore_index=True)
        df = df.drop(columns=['_n', '_p'])
        
        os.makedirs("output", exist_ok=True)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        combined_file = f"output/maps_COMBINED_{timestamp}.xlsx"
        
        with pd.ExcelWriter(combined_file, engine='openpyxl') as writer:
            df.to_excel(writer, index=False, sheet_name='All_Businesses')
            ws = writer.sheets['All_Businesses']
            for i, col in enumerate(df.columns):
                max_len = max(df[col].astype(str).map(len).max(), len(col)) + 2
                ws.column_dimensions[chr(65 + i)].width = min(max_len, 60)
        
        print(f"✓ Combined file: {combined_file}")
        print(f"✓ Total unique records: {len(df)}")
    
    # Final Summary
    print(f"\n{'='*70}")
    print(f"BULK SCRAPING COMPLETE")
    print(f"{'='*70}")
    print(f"Queries processed: {len(queries)}")
    print(f"New businesses scraped: {len(all_businesses)}")
    if db:
        stats = db.get_stats()
        print(f"Total in database: {stats['total']}")
    print(f"Files saved: {len(saved_files)}")
    for f in saved_files:
        if f:
            print(f"  → {f}")
    print(f"{'='*70}\n")


if __name__ == "__main__":
    asyncio.run(main())