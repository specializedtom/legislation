"""
Australian Legislation API Pipeline

A Python pipeline for interacting with the Federal Register of Legislation API
(https://api.prod.legislation.gov.au)

This pipeline provides functionality to:
- Search for legislation titles
- Retrieve document details and metadata
- Download legislation content in various formats
- Handle pagination and rate limiting
- Cache results for efficiency
"""

import requests
import json
import time
from typing import Optional, Dict, List, Any, Generator
from dataclasses import dataclass, field, asdict
from datetime import datetime
from pathlib import Path
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class LegislationTitle:
    """Represents a legislation title from the API"""
    id: str
    name: str
    makingDate: str
    collection: str
    subCollection: Optional[str]
    isPrincipal: bool
    isInForce: bool
    status: str
    year: int
    number: int
    seriesType: str
    # Additional fields can be added as needed
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class Document:
    """Represents a legislation document"""
    id: str
    titleId: str
    name: str
    type: str
    format: str
    madeDate: str
    registeredDate: str
    versionNumber: Optional[int] = None
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class LegislationAPIPipeline:
    """
    Pipeline for interacting with the Australian Legislation API
    
    Example usage:
        pipeline = LegislationAPIPipeline()
        
        # Search for titles
        titles = pipeline.search_titles("Environment", max_results=10)
        
        # Get documents for a title
        docs = pipeline.get_documents(title_id="C2013A00017")
        
        # Download content
        content = pipeline.download_content(document_id="...")
    """
    
    BASE_URL = "https://api.prod.legislation.gov.au/v1"
    DEFAULT_TIMEOUT = 30
    RATE_LIMIT_DELAY = 0.5  # seconds between requests
    
    def __init__(self, timeout: int = DEFAULT_TIMEOUT, cache_dir: Optional[str] = None):
        """
        Initialize the pipeline
        
        Args:
            timeout: Request timeout in seconds
            cache_dir: Optional directory to cache responses
        """
        self.timeout = timeout
        self.cache_dir = Path(cache_dir) if cache_dir else None
        self.session = requests.Session()
        self.session.headers.update({
            'Accept': 'application/json',
            'User-Agent': 'LegislationAPIPipeline/1.0'
        })
        
        if self.cache_dir:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
            
        logger.info(f"Initialized LegislationAPIPipeline with base URL: {self.BASE_URL}")
    
    def _make_request_with_filter(
        self, 
        endpoint: str, 
        params: Dict,
        filter_expr: str
    ) -> Dict[str, Any]:
        """
        Make a request with an OData filter using proper URL encoding
        
        This method uses curl-style URL encoding for OData filters which can contain
        special characters like parentheses and quotes.
        """
        import urllib.parse
        
        url = f"{self.BASE_URL}/{endpoint.lstrip('/')}"
        
        # Build query string with properly encoded filter
        query_params = dict(params)
        
        # Use urllib to properly encode the filter
        encoded_filter = urllib.parse.quote(filter_expr, safe="()='', ")
        query_params['$filter'] = filter_expr  # requests will handle encoding
        
        try:
            logger.debug(f"Making filtered request to: {url} with filter: {filter_expr}")
            response = self.session.get(
                url,
                params=query_params,
                timeout=self.timeout
            )
            response.raise_for_status()
            data = response.json()
            
            # Rate limiting
            time.sleep(self.RATE_LIMIT_DELAY)
            
            return data
            
        except requests.exceptions.RequestException as e:
            logger.warning(f"Filtered request failed: {e}")
            raise
    
    def _make_request(
        self, 
        endpoint: str, 
        params: Optional[Dict] = None,
        use_cache: bool = True
    ) -> Dict[str, Any]:
        """
        Make an HTTP request to the API with error handling and caching
        
        Args:
            endpoint: API endpoint (without base URL)
            params: Query parameters
            use_cache: Whether to use cached response if available
            
        Returns:
            JSON response as dictionary
        """
        url = f"{self.BASE_URL}/{endpoint.lstrip('/')}"
        cache_key = None
        
        # Check cache
        if use_cache and self.cache_dir:
            cache_key = f"{endpoint}_{json.dumps(params or {})}".replace('/', '_').replace('?', '_')
            cache_file = self.cache_dir / f"{cache_key}.json"
            if cache_file.exists():
                logger.debug(f"Using cached response: {cache_file}")
                with open(cache_file, 'r') as f:
                    return json.load(f)
        
        try:
            logger.debug(f"Making request to: {url}")
            # Use params= for proper URL encoding of special characters in OData filters
            response = self.session.get(
                url, 
                params=params, 
                timeout=self.timeout
            )
            response.raise_for_status()
            data = response.json()
            
            # Cache response
            if use_cache and self.cache_dir and cache_key:
                cache_file = self.cache_dir / f"{cache_key}.json"
                with open(cache_file, 'w') as f:
                    json.dump(data, f)
                    
            # Rate limiting
            time.sleep(self.RATE_LIMIT_DELAY)
            
            return data
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Request failed: {e}")
            raise
    
    def search_titles(
        self, 
        query: Optional[str] = None,
        collection: Optional[str] = None,
        status: Optional[str] = None,
        max_results: int = 100,
        **kwargs
    ) -> List[LegislationTitle]:
        """
        Search for legislation titles
        
        Args:
            query: Search query string (searches in name field using contains)
            collection: Filter by collection (e.g., 'Act', 'LegislativeInstrument')
            status: Filter by status (e.g., 'InForce', 'Repealed')
            max_results: Maximum number of results to return
            **kwargs: Additional query parameters
            
        Returns:
            List of LegislationTitle objects
        """
        titles = []
        skip = 0
        top = min(max_results, 100)  # API max per page
        
        # Build filter expression
        filters = []
        if query:
            # Use contains for search queries
            filters.append(f"contains(name,'{query}')")
        if collection:
            filters.append(f"collection eq '{collection}'")
        if status:
            filters.append(f"status eq '{status}'")
        
        filter_expr = " and ".join(filters) if filters else None
        
        while len(titles) < max_results:
            params = {
                '$top': top,
                '$skip': skip,
                **kwargs
            }
            
            # Only add filter if we have one - the API doesn't like empty or complex combined filters
            if filter_expr:
                # Make request with proper URL encoding using requests library
                endpoint = "titles"
                try:
                    data = self._make_request_with_filter(endpoint, params, filter_expr)
                    value = data.get('value', [])
                    
                    if not value:
                        break
                        
                    for item in value:
                        title = LegislationTitle(
                            id=item.get('id', ''),
                            name=item.get('name', ''),
                            makingDate=item.get('makingDate', ''),
                            collection=item.get('collection', ''),
                            subCollection=item.get('subCollection'),
                            isPrincipal=item.get('isPrincipal', False),
                            isInForce=item.get('isInForce', False),
                            status=item.get('status', ''),
                            year=item.get('year', 0),
                            number=item.get('number', 0),
                            seriesType=item.get('seriesType', '')
                        )
                        titles.append(title)
                    
                    # Check for next page
                    next_link = data.get('@odata.nextLink')
                    if not next_link:
                        break
                        
                    skip += top
                    
                except Exception as e:
                    # If combined filter fails, try without status filter
                    if status and collection:
                        simpler_filter = f"contains(name,'{query}') and collection eq '{collection}'" if query else f"collection eq '{collection}'"
                        logger.info(f"Retrying with simpler filter: {simpler_filter}")
                        data = self._make_request_with_filter(endpoint, params, simpler_filter)
                        value = data.get('value', [])
                        
                        for item in value:
                            title = LegislationTitle(
                                id=item.get('id', ''),
                                name=item.get('name', ''),
                                makingDate=item.get('makingDate', ''),
                                collection=item.get('collection', ''),
                                subCollection=item.get('subCollection'),
                                isPrincipal=item.get('isPrincipal', False),
                                isInForce=item.get('isInForce', False),
                                status=item.get('status', ''),
                                year=item.get('year', 0),
                                number=item.get('number', 0),
                                seriesType=item.get('seriesType', '')
                            )
                            titles.append(title)
                        
                        skip += top
                    else:
                        logger.error(f"Error searching titles: {e}")
                        break
            else:
                endpoint = "titles"
                data = self._make_request(endpoint, params)
                value = data.get('value', [])
                
                if not value:
                    break
                    
                for item in value:
                    title = LegislationTitle(
                        id=item.get('id', ''),
                        name=item.get('name', ''),
                        makingDate=item.get('makingDate', ''),
                        collection=item.get('collection', ''),
                        subCollection=item.get('subCollection'),
                        isPrincipal=item.get('isPrincipal', False),
                        isInForce=item.get('isInForce', False),
                        status=item.get('status', ''),
                        year=item.get('year', 0),
                        number=item.get('number', 0),
                        seriesType=item.get('seriesType', '')
                    )
                    titles.append(title)
                
                # Check for next page
                next_link = data.get('@odata.nextLink')
                if not next_link:
                    break
                    
                skip += top
        
        return titles[:max_results]
    
    def get_title_by_id(self, title_id: str) -> Optional[LegislationTitle]:
        """
        Get a specific title by ID
        
        Args:
            title_id: The title ID (e.g., 'C2013A00017')
            
        Returns:
            LegislationTitle object or None if not found
        """
        try:
            # Use filter query since direct key lookup doesn't work on this API
            data = self._make_request_with_filter("titles", {'$top': 1}, f"id eq '{title_id}'")
            value = data.get('value', [])
            
            if not value:
                return None
                
            item = value[0]
            return LegislationTitle(
                id=item.get('id', ''),
                name=item.get('name', ''),
                makingDate=item.get('makingDate', ''),
                collection=item.get('collection', ''),
                subCollection=item.get('subCollection'),
                isPrincipal=item.get('isPrincipal', False),
                isInForce=item.get('isInForce', False),
                status=item.get('status', ''),
                year=item.get('year', 0),
                number=item.get('number', 0),
                seriesType=item.get('seriesType', '')
            )
        except Exception as e:
            logger.error(f"Error getting title {title_id}: {e}")
            return None
    
    def get_documents(
        self,
        title_id: str,
        doc_type: Optional[str] = None,
        format: Optional[str] = None,
        **kwargs
    ) -> List[Dict[str, Any]]:
        """
        Get documents for a specific title
        
        Args:
            title_id: The title ID
            doc_type: Filter by document type (e.g., 'Primary')
            format: Filter by format (e.g., 'Pdf', 'Word', 'Xml')
            **kwargs: Additional query parameters
            
        Returns:
            List of document dictionaries
        """
        documents = []
        
        # Build filter expression - use OData filter on the base endpoint
        filters = [f"titleId eq '{title_id}'"]
        if doc_type:
            filters.append(f"type eq '{doc_type}'")
        if format:
            filters.append(f"format eq '{format}'")
        
        filter_expr = " and ".join(filters)
        
        try:
            # Use the base /documents endpoint with $filter instead of /find()
            data = self._make_request_with_filter("documents", kwargs, filter_expr)
            value = data.get('value', [])
            
            for item in value:
                documents.append(item)
                
        except Exception as e:
            logger.warning(f"Error getting documents for {title_id}: {e}")
        
        return documents
    
    def download_content(
        self,
        document_id: str,
        output_path: Optional[str] = None,
        format: str = 'xml'
    ) -> Optional[bytes]:
        """
        Download content for a document
        
        Args:
            document_id: The document ID
            output_path: Optional path to save the content
            format: Content format ('xml', 'pdf', 'html')
            
        Returns:
            Content as bytes, or None if failed
        """
        try:
            # First get the document to find the content key
            # This is simplified - in practice you'd need to get the actual document ID
            url = f"{self.BASE_URL}/Content/{document_id}"
            
            response = self.session.get(url, timeout=self.timeout)
            response.raise_for_status()
            
            content = response.content
            
            if output_path:
                with open(output_path, 'wb') as f:
                    f.write(content)
                logger.info(f"Saved content to {output_path}")
            
            return content
            
        except Exception as e:
            logger.error(f"Error downloading content: {e}")
            return None
    
    def get_versions(
        self,
        title_id: str,
        as_at: Optional[str] = None,
        **kwargs
    ) -> List[Dict[str, Any]]:
        """
        Get versions of a title
        
        Args:
            title_id: The title ID
            as_at: Date to get versions as at (ISO format)
            **kwargs: Additional query parameters
            
        Returns:
            List of version dictionaries
        """
        versions = []
        
        # Build filter expression - use OData filter on the base endpoint
        filters = [f"titleId eq '{title_id}'"]
        
        filter_expr = " and ".join(filters)
        
        try:
            # Use the base /Versions endpoint with $filter instead of /find()
            data = self._make_request_with_filter("Versions", kwargs, filter_expr)
            versions = data.get('value', [])
        except Exception as e:
            logger.warning(f"Error getting versions for {title_id}: {e}")
        
        return versions
    
    def get_departments(self) -> List[Dict[str, Any]]:
        """
        Get list of departments
        
        Returns:
            List of department dictionaries
        """
        try:
            data = self._make_request("departments")
            return data.get('value', [])
        except Exception as e:
            logger.error(f"Error getting departments: {e}")
            return []
    
    def stream_titles(
        self,
        collection: Optional[str] = None,
        batch_size: int = 100
    ) -> Generator[List[LegislationTitle], None, None]:
        """
        Stream titles in batches (useful for large datasets)
        
        Args:
            collection: Filter by collection
            batch_size: Number of titles per batch
            
        Yields:
            Batches of LegislationTitle objects
        """
        skip = 0
        
        while True:
            params = {
                '$top': batch_size,
                '$skip': skip
            }
            
            if collection:
                params['$filter'] = f"collection eq '{collection}'"
            
            try:
                data = self._make_request("titles", params, use_cache=False)
                value = data.get('value', [])
                
                if not value:
                    break
                
                batch = [
                    LegislationTitle(
                        id=item.get('id', ''),
                        name=item.get('name', ''),
                        makingDate=item.get('makingDate', ''),
                        collection=item.get('collection', ''),
                        subCollection=item.get('subCollection'),
                        isPrincipal=item.get('isPrincipal', False),
                        isInForce=item.get('isInForce', False),
                        status=item.get('status', ''),
                        year=item.get('year', 0),
                        number=item.get('number', 0),
                        seriesType=item.get('seriesType', '')
                    )
                    for item in value
                ]
                
                yield batch
                skip += batch_size
                
            except Exception as e:
                logger.error(f"Error streaming titles: {e}")
                break


def main():
    """Example usage of the pipeline"""
    print("=" * 60)
    print("Australian Legislation API Pipeline Demo")
    print("=" * 60)
    
    # Initialize pipeline
    pipeline = LegislationAPIPipeline(cache_dir="./api_cache")
    
    # Example 1: Search for Environment-related Acts
    print("\n1. Searching for Environment-related legislation...")
    env_titles = pipeline.search_titles(
        query="Environment Protection",
        collection="Act",
        status="InForce",
        max_results=5
    )
    
    for title in env_titles:
        print(f"   - {title.name} ({title.year}) [{title.status}]")
    
    # Example 2: Get specific title by ID
    print("\n2. Getting specific title by ID...")
    if env_titles:
        sample_title = pipeline.get_title_by_id(env_titles[0].id)
        if sample_title:
            print(f"   Title: {sample_title.name}")
            print(f"   ID: {sample_title.id}")
            print(f"   Status: {sample_title.status}")
            print(f"   Collection: {sample_title.collection}")
    
    # Example 3: Get documents for a title
    print("\n3. Getting documents for a title...")
    if env_titles:
        docs = pipeline.get_documents(env_titles[0].id)
        print(f"   Found {len(docs)} documents")
        for doc in docs[:3]:  # Show first 3
            print(f"   - {doc.get('name', 'N/A')} ({doc.get('format', 'N/A')})")
    
    # Example 4: Get versions
    print("\n4. Getting versions for a title...")
    if env_titles:
        versions = pipeline.get_versions(env_titles[0].id)
        print(f"   Found {len(versions)} versions")
    
    # Example 5: Stream titles (demonstration with small batch)
    print("\n5. Streaming titles (first batch)...")
    for batch in pipeline.stream_titles(collection="Act", batch_size=5):
        print(f"   Received batch of {len(batch)} titles")
        for title in batch:
            print(f"   - {title.name}")
        break  # Only show first batch
    
    print("\n" + "=" * 60)
    print("Demo completed!")
    print("=" * 60)


if __name__ == "__main__":
    main()
